// -----------------------------------------------------------------------
// <copyright file="ModelSequenceEquality.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;

namespace Bifrost.Generators.Models;

/// <summary>
/// Structural sequence equality helpers for incremental generator IR models.
/// </summary>
internal static class ModelSequenceEquality
{
    /// <summary>
    /// Compares two <see cref="ImmutableArray{T}"/> instances element-by-element.
    /// </summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="left">The first array.</param>
    /// <param name="right">The second array.</param>
    /// <returns><see langword="true"/> when both have the same default state and equal elements.</returns>
    public static bool ImmutableArrayEquals<T>(ImmutableArray<T> left, ImmutableArray<T> right)
    {
        if (left.IsDefault != right.IsDefault)
        {
            return false;
        }

        if (left.IsDefault)
        {
            return true;
        }

        if (left.Length != right.Length)
        {
            return false;
        }

        var comparer = EqualityComparer<T>.Default;
        for (var i = 0; i < left.Length; i++)
        {
            if (!comparer.Equals(left[i], right[i]))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Computes an order-sensitive hash code for an <see cref="ImmutableArray{T}"/>.
    /// </summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="array">The array to hash.</param>
    /// <returns>The structural hash code.</returns>
    public static int ImmutableArrayHashCode<T>(ImmutableArray<T> array)
    {
        if (array.IsDefault)
        {
            return 0;
        }

        unchecked
        {
            var hash = 17 + array.Length;
            var comparer = EqualityComparer<T>.Default;
            for (var i = 0; i < array.Length; i++)
            {
                var item = array[i];
                hash = (hash * 31) + (item is null ? 0 : comparer.GetHashCode(item));
            }

            return hash;
        }
    }
}
