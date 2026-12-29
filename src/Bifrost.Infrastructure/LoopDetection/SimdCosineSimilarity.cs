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

using Bifrost.Buffers;
using Bifrost.Numerics;

namespace Bifrost.Infrastructure.LoopDetection;

/// <summary>
/// Hardware-accelerated SIMD cosine similarity kernels using <see cref="VectorMath"/>,
/// <see cref="Vector256{T}"/>, and <see cref="Vector{T}"/> for zero-allocation embedding comparison in loop detection.
/// </summary>
public static class SimdCosineSimilarity
{
    private const int StackNormThreshold = 64;

    /// <summary>
    /// The smallest sum of squares that the float kernels may report. Below it, the squares are near or under the smallest
    /// normal float (about 1.2e-38) and lose their digits, so the double-precision scalar path computes the sum.
    /// </summary>
    private const double MinPreciseSumOfSquares = 1e-30;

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

        if (left.IsEmpty)
        {
            return 0.0;
        }

        if (RequiresDoublePrecisionNorms(left, right))
        {
            return ComputeScalarCosineDouble(left, right);
        }

        double similarity = VectorMath.CosineSimilarity(left, right);
        return similarity == 0.0 ? ComputeScalarCosineDouble(left, right) : similarity;
    }

    /// <summary>
    /// Computes the maximum pairwise cosine similarity across a span of embedding vectors.
    /// </summary>
    /// <param name="embeddings">The embedding vectors to compare.</param>
    /// <returns>The maximum pairwise cosine similarity, or <c>0.0</c> when fewer than two vectors exist.</returns>
    public static double MaxPairwiseCosineSimilarity(ReadOnlySpan<ReadOnlyMemory<float>> embeddings)
    {
        var count = embeddings.Length;
        if (count < 2)
        {
            return 0.0;
        }

        using var normLease = count <= StackNormThreshold ? default : PooledArrayLease<double>.Rent(count);
        Span<double> stackScratch = stackalloc double[StackNormThreshold];
        Span<double> invNorms = count <= StackNormThreshold
            ? stackScratch.Slice(0, count)
            : normLease.Span;

        for (var i = 0; i < count; i++)
        {
            invNorms[i] = ComputeInverseNorm(embeddings[i].Span);
        }

        var maxSimilarity = double.NegativeInfinity;
        var anyCompared = false;
        for (var i = 0; i < count - 1; i++)
        {
            var left = embeddings[i].Span;
            if (left.IsEmpty)
            {
                continue;
            }

            if (UpdateMaxMemoryPairwise(embeddings, invNorms, i, left, invNorms[i], ref maxSimilarity, ref anyCompared))
            {
                return double.NaN;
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

        using var normLease = count <= StackNormThreshold ? default : PooledArrayLease<double>.Rent(count);
        Span<double> stackScratch = stackalloc double[StackNormThreshold];
        Span<double> invNorms = count <= StackNormThreshold
            ? stackScratch.Slice(0, count)
            : normLease.Span;

        for (var i = 0; i < count; i++)
        {
            var vec = embeddings[i];
            invNorms[i] = vec is null || vec.Length == 0 ? 0.0 : ComputeInverseNorm(vec);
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

            if (UpdateMaxArrayPairwise(embeddings, invNorms, i, left, invNorms[i], ref maxSimilarity, ref anyCompared))
            {
                return double.NaN;
            }
        }

        return anyCompared ? maxSimilarity : 0.0;
    }

    private static bool UpdateMaxMemoryPairwise(
        ReadOnlySpan<ReadOnlyMemory<float>> embeddings,
        ReadOnlySpan<double> invNorms,
        int leftIndex,
        ReadOnlySpan<float> left,
        double invLeft,
        ref double maxSimilarity,
        ref bool anyCompared)
    {
        for (var j = leftIndex + 1; j < embeddings.Length; j++)
        {
            var right = embeddings[j].Span;
            if (right.Length != left.Length)
            {
                continue;
            }

            var similarity = PairwiseSimilarityWithNorms(left, invLeft, right, invNorms[j]);
            if (double.IsNaN(similarity))
            {
                return true;
            }

            if (anyCompared && !(similarity > maxSimilarity))
            {
                continue;
            }

            maxSimilarity = similarity;
            anyCompared = true;
        }

        return false;
    }

    private static bool UpdateMaxArrayPairwise(
        IReadOnlyList<float[]?> embeddings,
        ReadOnlySpan<double> invNorms,
        int leftIndex,
        ReadOnlySpan<float> leftSpan,
        double invLeft,
        ref double maxSimilarity,
        ref bool anyCompared)
    {
        int count = embeddings.Count;
        for (var j = leftIndex + 1; j < count; j++)
        {
            var right = embeddings[j];
            if (right is null || right.Length != leftSpan.Length)
            {
                continue;
            }

            var similarity = PairwiseSimilarityWithNorms(leftSpan, invLeft, right, invNorms[j]);
            if (double.IsNaN(similarity))
            {
                return true;
            }

            if (anyCompared && !(similarity > maxSimilarity))
            {
                continue;
            }

            maxSimilarity = similarity;
            anyCompared = true;
        }

        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool RequiresDoublePrecisionNorms(ReadOnlySpan<float> left, ReadOnlySpan<float> right)
    {
        double leftSq = ComputeSumOfSquaresSimd(left);
        if (!(leftSq >= MinPreciseSumOfSquares))
        {
            return true;
        }

        double rightSq = ComputeSumOfSquaresSimd(right);
        return !(rightSq >= MinPreciseSumOfSquares);
    }

    private static double ComputeScalarCosineDouble(ReadOnlySpan<float> left, ReadOnlySpan<float> right)
    {
        double dot = 0.0;
        double sumSqLeft = 0.0;
        double sumSqRight = 0.0;
        for (var i = 0; i < left.Length; i++)
        {
            double a = left[i];
            double b = right[i];
            if (!double.IsFinite(a) || !double.IsFinite(b))
            {
                return double.NaN;
            }

            dot += a * b;
            sumSqLeft += a * a;
            sumSqRight += b * b;
        }

        if (sumSqLeft <= 0.0 || sumSqRight <= 0.0)
        {
            return 0.0;
        }

        double denomProduct = sumSqLeft * sumSqRight;
        if (double.IsFinite(denomProduct) && denomProduct > 0.0)
        {
            return Math.Clamp(dot / Math.Sqrt(denomProduct), -1.0, 1.0);
        }

        double denominator = Math.Sqrt(sumSqLeft) * Math.Sqrt(sumSqRight);
        return denominator == 0.0 ? 0.0 : Math.Clamp(dot / denominator, -1.0, 1.0);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double ComputeInverseNorm(ReadOnlySpan<float> span)
    {
        if (span.IsEmpty)
        {
            return 0.0;
        }

        double sumSq = ComputeSumOfSquaresSimd(span);
        if (double.IsFinite(sumSq) && sumSq >= MinPreciseSumOfSquares)
        {
            return 1.0 / Math.Sqrt(sumSq);
        }

        double sumSqDouble = 0.0;
        for (var i = 0; i < span.Length; i++)
        {
            double v = span[i];
            sumSqDouble += v * v;
        }

        if (sumSqDouble <= 0.0)
        {
            return 0.0;
        }

        if (!double.IsFinite(sumSqDouble))
        {
            return double.NaN;
        }

        return 1.0 / Math.Sqrt(sumSqDouble);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double PairwiseSimilarityWithNorms(
        ReadOnlySpan<float> left,
        double invLeft,
        ReadOnlySpan<float> right,
        double invRight)
    {
        if (double.IsNaN(invLeft) || double.IsNaN(invRight))
        {
            return CosineSimilarity(left, right);
        }

        var invProduct = invLeft * invRight;
        if (invProduct <= 0.0)
        {
            return 0.0;
        }

        double dot = ComputeDotSimd(left, right);
        if (!double.IsFinite(dot) || dot == 0.0 || invProduct > 1e30)
        {
            dot = ComputeScalarDotDouble(left, right);
            if (!double.IsFinite(dot))
            {
                return CosineSimilarity(left, right);
            }
        }

        var similarity = dot * invProduct;
        return double.IsFinite(similarity) ? Math.Clamp(similarity, -1.0, 1.0) : CosineSimilarity(left, right);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double ComputeSumOfSquaresSimd(ReadOnlySpan<float> span)
    {
        ref var srcRef = ref MemoryMarshal.GetReference(span);
        var length = span.Length;
        var i = 0;
        double sum = 0.0;

        if (Vector256.IsHardwareAccelerated && length >= Vector256<float>.Count)
        {
            sum = SumSquaresVector256(ref srcRef, length, out i);
        }
        else if (Vector.IsHardwareAccelerated && length >= Vector<float>.Count)
        {
            var width = Vector<float>.Count;
            var acc = Vector<float>.Zero;
            for (; i <= length - width; i += width)
            {
                var v = Vector.LoadUnsafe(ref srcRef, (nuint)i);
                acc += v * v;
            }

            sum = Vector.Sum(acc);
        }

        double tail = 0.0;
        for (; i < length; i++)
        {
            double v = Unsafe.Add(ref srcRef, i);
            tail += v * v;
        }

        return sum + tail;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double SumSquaresVector256(ref float srcRef, int length, out int index)
    {
        var acc0 = Vector256<float>.Zero;
        var acc1 = Vector256<float>.Zero;
        var unrolledEnd = length - (Vector256<float>.Count * 2);
        var i = 0;

        if (Fma.IsSupported)
        {
            for (; i <= unrolledEnd; i += Vector256<float>.Count * 2)
            {
                var v0 = Vector256.LoadUnsafe(ref srcRef, (nuint)i);
                var v1 = Vector256.LoadUnsafe(ref srcRef, (nuint)(i + Vector256<float>.Count));
                acc0 = Fma.MultiplyAdd(v0, v0, acc0);
                acc1 = Fma.MultiplyAdd(v1, v1, acc1);
            }

            if (i <= length - Vector256<float>.Count)
            {
                var v0 = Vector256.LoadUnsafe(ref srcRef, (nuint)i);
                acc0 = Fma.MultiplyAdd(v0, v0, acc0);
                i += Vector256<float>.Count;
            }
        }
        else
        {
            for (; i <= unrolledEnd; i += Vector256<float>.Count * 2)
            {
                var v0 = Vector256.LoadUnsafe(ref srcRef, (nuint)i);
                var v1 = Vector256.LoadUnsafe(ref srcRef, (nuint)(i + Vector256<float>.Count));
                acc0 += v0 * v0;
                acc1 += v1 * v1;
            }

            if (i <= length - Vector256<float>.Count)
            {
                var v0 = Vector256.LoadUnsafe(ref srcRef, (nuint)i);
                acc0 += v0 * v0;
                i += Vector256<float>.Count;
            }
        }

        index = i;
        return Vector256.Sum(acc0 + acc1);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double ComputeDotSimd(ReadOnlySpan<float> left, ReadOnlySpan<float> right)
    {
        ref var leftRef = ref MemoryMarshal.GetReference(left);
        ref var rightRef = ref MemoryMarshal.GetReference(right);
        var length = left.Length;
        var i = 0;
        double sum = 0.0;

        if (Vector256.IsHardwareAccelerated && length >= Vector256<float>.Count)
        {
            sum = DotVector256(ref leftRef, ref rightRef, length, out i);
        }
        else if (Vector.IsHardwareAccelerated && length >= Vector<float>.Count)
        {
            var width = Vector<float>.Count;
            var acc = Vector<float>.Zero;
            for (; i <= length - width; i += width)
            {
                var l = Vector.LoadUnsafe(ref leftRef, (nuint)i);
                var r = Vector.LoadUnsafe(ref rightRef, (nuint)i);
                acc += l * r;
            }

            sum = Vector.Sum(acc);
        }

        double tail = 0.0;
        for (; i < length; i++)
        {
            tail += (double)Unsafe.Add(ref leftRef, i) * Unsafe.Add(ref rightRef, i);
        }

        return sum + tail;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static double DotVector256(ref float leftRef, ref float rightRef, int length, out int index)
    {
        var acc0 = Vector256<float>.Zero;
        var acc1 = Vector256<float>.Zero;
        var unrolledEnd = length - (Vector256<float>.Count * 2);
        var i = 0;

        if (Fma.IsSupported)
        {
            for (; i <= unrolledEnd; i += Vector256<float>.Count * 2)
            {
                var l0 = Vector256.LoadUnsafe(ref leftRef, (nuint)i);
                var r0 = Vector256.LoadUnsafe(ref rightRef, (nuint)i);
                var l1 = Vector256.LoadUnsafe(ref leftRef, (nuint)(i + Vector256<float>.Count));
                var r1 = Vector256.LoadUnsafe(ref rightRef, (nuint)(i + Vector256<float>.Count));
                acc0 = Fma.MultiplyAdd(l0, r0, acc0);
                acc1 = Fma.MultiplyAdd(l1, r1, acc1);
            }

            if (i <= length - Vector256<float>.Count)
            {
                var l0 = Vector256.LoadUnsafe(ref leftRef, (nuint)i);
                var r0 = Vector256.LoadUnsafe(ref rightRef, (nuint)i);
                acc0 = Fma.MultiplyAdd(l0, r0, acc0);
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
                acc0 += l0 * r0;
                acc1 += l1 * r1;
            }

            if (i <= length - Vector256<float>.Count)
            {
                var l0 = Vector256.LoadUnsafe(ref leftRef, (nuint)i);
                var r0 = Vector256.LoadUnsafe(ref rightRef, (nuint)i);
                acc0 += l0 * r0;
                i += Vector256<float>.Count;
            }
        }

        index = i;
        return Vector256.Sum(acc0 + acc1);
    }

    private static double ComputeScalarDotDouble(ReadOnlySpan<float> left, ReadOnlySpan<float> right)
    {
        double sum = 0.0;
        for (var i = 0; i < left.Length; i++)
        {
            sum += (double)left[i] * right[i];
        }

        return sum;
    }
}
