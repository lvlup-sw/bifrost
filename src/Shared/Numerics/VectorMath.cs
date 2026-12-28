// =============================================================================
// <copyright file="VectorMath.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Numerics;
using Bifrost.Conventions;

namespace Bifrost.Numerics;

/// <summary>
/// Canonical hardware-SIMD-accelerated vector similarity primitives using <see cref="Vector{T}"/>
/// with <see cref="double"/> accumulation so no external package dependency or float-norm overflow
/// can occur (BFI021).
/// </summary>
[ResourcePrimitive]
internal static class VectorMath
{
    /// <summary>
    /// The smallest sum of squares that the float path may report. Below it, the squares are near or under the
    /// smallest normal float (about 1.2e-38) and lose their digits or become zero, so the double path computes the result.
    /// </summary>
    private const double MinPreciseSumOfSquares = 1e-30;

    /// <summary>
    /// Computes the cosine similarity in <c>[-1.0, 1.0]</c> between two equal-length non-empty vectors,
    /// returning <c>0.0</c> when either vector has zero magnitude.
    /// </summary>
    /// <param name="left">The first embedding vector.</param>
    /// <param name="right">The second embedding vector.</param>
    /// <returns>The cosine similarity clamped to <c>[-1.0, 1.0]</c>, or <c>0.0</c> for zero-norm inputs.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="left"/> and <paramref name="right"/> differ in length or are empty.</exception>
    public static double CosineSimilarity(ReadOnlySpan<float> left, ReadOnlySpan<float> right)
    {
        if (left.IsEmpty)
        {
            throw new ArgumentException("Vectors cannot be empty.", nameof(left));
        }

        if (left.Length != right.Length)
        {
            throw new ArgumentException(
                $"Vector dimensions must match (left: {left.Length}, right: {right.Length}).",
                nameof(right));
        }

        return CosineSimilarityUnchecked(left, right);
    }

    /// <summary>
    /// Computes the cosine similarity between two vectors when their lengths match and are non-empty,
    /// or returns <c>0.0</c> when either vector is empty or dimensions mismatch.
    /// </summary>
    /// <param name="left">The first embedding vector.</param>
    /// <param name="right">The second embedding vector.</param>
    /// <returns>The cosine similarity in <c>[-1.0, 1.0]</c>, or <c>0.0</c>.</returns>
    public static double CosineSimilarityOrZero(ReadOnlySpan<float> left, ReadOnlySpan<float> right)
    {
        if (left.IsEmpty || left.Length != right.Length)
        {
            return 0.0;
        }

        return CosineSimilarityUnchecked(left, right);
    }

    private static double CosineSimilarityUnchecked(ReadOnlySpan<float> left, ReadOnlySpan<float> right)
    {
        int i = 0;
        double dot = 0.0;
        double sumSqLeft = 0.0;
        double sumSqRight = 0.0;

        if (Vector.IsHardwareAccelerated && left.Length >= Vector<float>.Count)
        {
            int width = Vector<float>.Count;
            int simdLimit = left.Length - (left.Length % width);
            for (; i < simdLimit; i += width)
            {
                var va = new Vector<float>(left.Slice(i, width));
                var vb = new Vector<float>(right.Slice(i, width));
                float segDot = Vector.Dot(va, vb);
                float segLeft = Vector.Dot(va, va);
                float segRight = Vector.Dot(vb, vb);
                if (!float.IsFinite(segDot) || !float.IsFinite(segLeft) || !float.IsFinite(segRight))
                {
                    return CosineSimilarityDoubleFallback(left, right);
                }

                dot += segDot;
                sumSqLeft += segLeft;
                sumSqRight += segRight;
            }
        }

        for (; i < left.Length; i++)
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

        if (sumSqLeft < MinPreciseSumOfSquares || sumSqRight < MinPreciseSumOfSquares)
        {
            return CosineSimilarityDoubleFallback(left, right);
        }

        double denominator = Math.Sqrt(sumSqLeft) * Math.Sqrt(sumSqRight);
        return Math.Clamp(dot / denominator, -1.0, 1.0);
    }

    private static double CosineSimilarityDoubleFallback(ReadOnlySpan<float> left, ReadOnlySpan<float> right)
    {
        double dot = 0.0;
        double sumSqLeft = 0.0;
        double sumSqRight = 0.0;
        for (int i = 0; i < left.Length; i++)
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

        if (sumSqLeft == 0.0 || sumSqRight == 0.0)
        {
            return 0.0;
        }

        double denom = Math.Sqrt(sumSqLeft) * Math.Sqrt(sumSqRight);
        return denom == 0.0 ? 0.0 : Math.Clamp(dot / denom, -1.0, 1.0);
    }
}
