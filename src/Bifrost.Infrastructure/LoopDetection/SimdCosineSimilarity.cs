// =============================================================================
// <copyright file="SimdCosineSimilarity.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Runtime.Intrinsics.X86;

namespace Bifrost.Infrastructure.LoopDetection;

/// <summary>
/// Hardware-accelerated SIMD cosine similarity kernels using <see cref="Vector256{T}"/>
/// and <see cref="Vector{T}"/> for zero-allocation embedding comparison in loop detection.
/// </summary>
public static class SimdCosineSimilarity
{
    /// <summary>
    /// Computes the cosine similarity between two equal-length embedding spans in a single pass.
    /// </summary>
    /// <param name="left">The first embedding vector.</param>
    /// <param name="right">The second embedding vector.</param>
    /// <returns>
    /// Cosine similarity in <c>[-1.0, 1.0]</c>, or <c>0.0</c> if spans are empty or either norm is zero.
    /// </returns>
    /// <exception cref="ArgumentException">
    /// Thrown when <paramref name="left"/> and <paramref name="right"/> have different lengths.
    /// </exception>
    public static double CosineSimilarity(ReadOnlySpan<float> left, ReadOnlySpan<float> right)
    {
        if (left.Length != right.Length)
        {
            throw new ArgumentException("Embedding spans must have identical lengths.", nameof(right));
        }

        var length = left.Length;
        if (length == 0)
        {
            return 0.0;
        }

        ref var leftRef = ref MemoryMarshal.GetReference(left);
        ref var rightRef = ref MemoryMarshal.GetReference(right);

        double dot;
        double normLeft;
        double normRight;
        var usedSimd = false;

        if (Vector256.IsHardwareAccelerated && length >= Vector256<float>.Count)
        {
            ComputeVector256(ref leftRef, ref rightRef, length, out dot, out normLeft, out normRight);
            usedSimd = true;
        }
        else if (Vector.IsHardwareAccelerated && length >= Vector<float>.Count)
        {
            ComputeVectorPortable(ref leftRef, ref rightRef, length, out dot, out normLeft, out normRight);
            usedSimd = true;
        }
        else
        {
            ComputeScalar(ref leftRef, ref rightRef, 0, length, out dot, out normLeft, out normRight);
        }

        var denomProduct = normLeft * normRight;
        if (usedSimd && (denomProduct <= 0.0 || !double.IsFinite(denomProduct) || !double.IsFinite(dot)))
        {
            ComputeScalar(ref leftRef, ref rightRef, 0, length, out dot, out normLeft, out normRight);
            denomProduct = normLeft * normRight;
        }

        if (denomProduct <= 0.0)
        {
            return 0.0;
        }

        var similarity = dot / Math.Sqrt(denomProduct);
        return Math.Clamp(similarity, -1.0, 1.0);
    }

    /// <summary>
    /// Computes the maximum pairwise cosine similarity across a span of embedding vectors.
    /// </summary>
    /// <param name="embeddings">The embedding vectors to compare.</param>
    /// <returns>The maximum pairwise cosine similarity, or <c>0.0</c> when fewer than two vectors exist.</returns>
    public static double MaxPairwiseCosineSimilarity(ReadOnlySpan<ReadOnlyMemory<float>> embeddings)
    {
        if (embeddings.Length < 2)
        {
            return 0.0;
        }

        var maxSimilarity = double.NegativeInfinity;
        var anyCompared = false;
        for (var i = 0; i < embeddings.Length - 1; i++)
        {
            var left = embeddings[i].Span;
            if (left.IsEmpty)
            {
                continue;
            }

            for (var j = i + 1; j < embeddings.Length; j++)
            {
                var right = embeddings[j].Span;
                if (right.Length != left.Length)
                {
                    continue;
                }

                var similarity = CosineSimilarity(left, right);
                if (!anyCompared || similarity > maxSimilarity)
                {
                    maxSimilarity = similarity;
                    anyCompared = true;
                }
            }
        }

        return anyCompared ? maxSimilarity : 0.0;
    }

    /// <summary>
    /// Computes the maximum pairwise cosine similarity across a read-only list of float arrays.
    /// </summary>
    /// <param name="embeddings">The embedding arrays to compare.</param>
    /// <returns>The maximum pairwise cosine similarity, or <c>0.0</c> when fewer than two non-null arrays exist.</returns>
    public static double MaxPairwiseCosineSimilarity(IReadOnlyList<float[]?> embeddings)
    {
        ArgumentNullException.ThrowIfNull(embeddings);

        var count = embeddings.Count;
        if (count < 2)
        {
            return 0.0;
        }

        var maxSimilarity = double.NegativeInfinity;
        var anyCompared = false;
        for (var i = 0; i < count - 1; i++)
        {
            var left = embeddings[i];
            if (left is null || left.Length == 0)
            {
                continue;
            }

            ReadOnlySpan<float> leftSpan = left;
            for (var j = i + 1; j < count; j++)
            {
                var right = embeddings[j];
                if (right is null || right.Length != leftSpan.Length)
                {
                    continue;
                }

                var similarity = CosineSimilarity(leftSpan, right);
                if (!anyCompared || similarity > maxSimilarity)
                {
                    maxSimilarity = similarity;
                    anyCompared = true;
                }
            }
        }

        return anyCompared ? maxSimilarity : 0.0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ComputeVector256(
        ref float leftRef,
        ref float rightRef,
        int length,
        out double dot,
        out double normLeft,
        out double normRight)
    {
        var accDot0 = Vector256<float>.Zero;
        var accDot1 = Vector256<float>.Zero;
        var accLeft0 = Vector256<float>.Zero;
        var accLeft1 = Vector256<float>.Zero;
        var accRight0 = Vector256<float>.Zero;
        var accRight1 = Vector256<float>.Zero;

        var i = 0;
        var unrolledEnd = length - (Vector256<float>.Count * 2);

        if (Fma.IsSupported)
        {
            for (; i <= unrolledEnd; i += Vector256<float>.Count * 2)
            {
                var l0 = Vector256.LoadUnsafe(ref leftRef, (nuint)i);
                var r0 = Vector256.LoadUnsafe(ref rightRef, (nuint)i);
                var l1 = Vector256.LoadUnsafe(ref leftRef, (nuint)(i + Vector256<float>.Count));
                var r1 = Vector256.LoadUnsafe(ref rightRef, (nuint)(i + Vector256<float>.Count));

                accDot0 = Fma.MultiplyAdd(l0, r0, accDot0);
                accDot1 = Fma.MultiplyAdd(l1, r1, accDot1);
                accLeft0 = Fma.MultiplyAdd(l0, l0, accLeft0);
                accLeft1 = Fma.MultiplyAdd(l1, l1, accLeft1);
                accRight0 = Fma.MultiplyAdd(r0, r0, accRight0);
                accRight1 = Fma.MultiplyAdd(r1, r1, accRight1);
            }

            if (i <= length - Vector256<float>.Count)
            {
                var l0 = Vector256.LoadUnsafe(ref leftRef, (nuint)i);
                var r0 = Vector256.LoadUnsafe(ref rightRef, (nuint)i);
                accDot0 = Fma.MultiplyAdd(l0, r0, accDot0);
                accLeft0 = Fma.MultiplyAdd(l0, l0, accLeft0);
                accRight0 = Fma.MultiplyAdd(r0, r0, accRight0);
                i += Vector256<float>.Count;
            }
        }
        else
        {
            for (; i <= unrolledEnd; i += Vector256<float>.Count * 2)
            {
                var l0 = Vector256.LoadUnsafe(ref leftRef, (nuint)i);
                var r0 = Vector256.LoadUnsafe(ref rightRef, (nuint)i);
                var l1 = Vector256.LoadUnsafe(ref leftRef, (nuint)(i + Vector256<float>.Count));
                var r1 = Vector256.LoadUnsafe(ref rightRef, (nuint)(i + Vector256<float>.Count));

                accDot0 += l0 * r0;
                accDot1 += l1 * r1;
                accLeft0 += l0 * l0;
                accLeft1 += l1 * l1;
                accRight0 += r0 * r0;
                accRight1 += r1 * r1;
            }

            if (i <= length - Vector256<float>.Count)
            {
                var l0 = Vector256.LoadUnsafe(ref leftRef, (nuint)i);
                var r0 = Vector256.LoadUnsafe(ref rightRef, (nuint)i);
                accDot0 += l0 * r0;
                accLeft0 += l0 * l0;
                accRight0 += r0 * r0;
                i += Vector256<float>.Count;
            }
        }

        ComputeScalar(ref leftRef, ref rightRef, i, length, out var tailDot, out var tailLeft, out var tailRight);

        dot = Vector256.Sum(accDot0 + accDot1) + tailDot;
        normLeft = Vector256.Sum(accLeft0 + accLeft1) + tailLeft;
        normRight = Vector256.Sum(accRight0 + accRight1) + tailRight;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ComputeVectorPortable(
        ref float leftRef,
        ref float rightRef,
        int length,
        out double dot,
        out double normLeft,
        out double normRight)
    {
        var width = Vector<float>.Count;
        var accDot = Vector<float>.Zero;
        var accLeft = Vector<float>.Zero;
        var accRight = Vector<float>.Zero;

        var i = 0;
        for (; i <= length - width; i += width)
        {
            var l = Vector.LoadUnsafe(ref leftRef, (nuint)i);
            var r = Vector.LoadUnsafe(ref rightRef, (nuint)i);
            accDot += l * r;
            accLeft += l * l;
            accRight += r * r;
        }

        ComputeScalar(ref leftRef, ref rightRef, i, length, out var tailDot, out var tailLeft, out var tailRight);

        dot = Vector.Sum(accDot) + tailDot;
        normLeft = Vector.Sum(accLeft) + tailLeft;
        normRight = Vector.Sum(accRight) + tailRight;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void ComputeScalar(
        ref float leftRef,
        ref float rightRef,
        int start,
        int length,
        out double dot,
        out double normLeft,
        out double normRight)
    {
        double d = 0.0;
        double nl = 0.0;
        double nr = 0.0;

        for (var i = start; i < length; i++)
        {
            double lv = Unsafe.Add(ref leftRef, i);
            double rv = Unsafe.Add(ref rightRef, i);
            d += lv * rv;
            nl += lv * lv;
            nr += rv * rv;
        }

        dot = d;
        normLeft = nl;
        normRight = nr;
    }
}
