// -----------------------------------------------------------------------
// <copyright file="ModelSequenceEquality.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;

using Microsoft.CodeAnalysis;

namespace Strategos.Generators.Models;

/// <summary>
/// Structural sequence and diagnostic equality helpers for incremental generator IR models.
/// </summary>
internal static class ModelSequenceEquality
{
    /// <summary>
    /// Compares two <see cref="IReadOnlyList{T}"/> instances element-by-element.
    /// </summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="left">The first list.</param>
    /// <param name="right">The second list.</param>
    /// <returns><see langword="true"/> when both are null or contain equal elements in order.</returns>
    public static bool ListEquals<T>(IReadOnlyList<T>? left, IReadOnlyList<T>? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null || left.Count != right.Count)
        {
            return false;
        }

        var comparer = EqualityComparer<T>.Default;
        for (var i = 0; i < left.Count; i++)
        {
            if (!comparer.Equals(left[i], right[i]))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Computes an order-sensitive hash code for an <see cref="IReadOnlyList{T}"/>.
    /// </summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="list">The list to hash.</param>
    /// <returns>The structural hash code.</returns>
    public static int ListHashCode<T>(IReadOnlyList<T>? list)
    {
        if (list is null)
        {
            return 0;
        }

        unchecked
        {
            var hash = 17 + list.Count;
            var comparer = EqualityComparer<T>.Default;
            for (var i = 0; i < list.Count; i++)
            {
                var item = list[i];
                hash = (hash * 31) + (item is null ? 0 : comparer.GetHashCode(item));
            }

            return hash;
        }
    }

    /// <summary>
    /// Compares two <see cref="IReadOnlyCollection{T}"/> instances in enumeration order.
    /// </summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="left">The first collection.</param>
    /// <param name="right">The second collection.</param>
    /// <returns><see langword="true"/> when both are null or contain equal elements in order.</returns>
    public static bool CollectionEquals<T>(IReadOnlyCollection<T>? left, IReadOnlyCollection<T>? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null || left.Count != right.Count)
        {
            return false;
        }

        if (left is IReadOnlyList<T> leftList && right is IReadOnlyList<T> rightList)
        {
            return ListEquals(leftList, rightList);
        }

        return left.SequenceEqual(right);
    }

    /// <summary>
    /// Computes an order-sensitive hash code for an <see cref="IReadOnlyCollection{T}"/>.
    /// </summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="collection">The collection to hash.</param>
    /// <returns>The structural hash code.</returns>
    public static int CollectionHashCode<T>(IReadOnlyCollection<T>? collection)
    {
        if (collection is null)
        {
            return 0;
        }

        if (collection is IReadOnlyList<T> list)
        {
            return ListHashCode(list);
        }

        unchecked
        {
            var hash = 17 + collection.Count;
            var comparer = EqualityComparer<T>.Default;
            foreach (var item in collection)
            {
                hash = (hash * 31) + (item is null ? 0 : comparer.GetHashCode(item));
            }

            return hash;
        }
    }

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

    /// <summary>
    /// Compares two Roslyn <see cref="Location"/> values by file path and source span without pinning syntax tree identity.
    /// </summary>
    /// <param name="left">The first location.</param>
    /// <param name="right">The second location.</param>
    /// <returns><see langword="true"/> when both represent the same source location.</returns>
    public static bool LocationEquals(Location? left, Location? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null)
        {
            return false;
        }

        if (left.Kind != right.Kind || left.SourceSpan != right.SourceSpan)
        {
            return false;
        }

        var leftLineSpan = left.GetLineSpan();
        var rightLineSpan = right.GetLineSpan();
        if (leftLineSpan.Span != rightLineSpan.Span)
        {
            return false;
        }

        var leftPath = left.SourceTree?.FilePath ?? leftLineSpan.Path;
        var rightPath = right.SourceTree?.FilePath ?? rightLineSpan.Path;
        return string.Equals(leftPath, rightPath, StringComparison.Ordinal);
    }

    /// <summary>
    /// Computes a stable hash code for a Roslyn <see cref="Location"/>.
    /// </summary>
    /// <param name="location">The location to hash.</param>
    /// <returns>The structural hash code.</returns>
    public static int LocationHashCode(Location? location)
    {
        if (location is null)
        {
            return 0;
        }

        unchecked
        {
            var lineSpan = location.GetLineSpan();
            var path = location.SourceTree?.FilePath ?? lineSpan.Path;
            var hash = (int)location.Kind;
            hash = (hash * 31) + location.SourceSpan.GetHashCode();
            hash = (hash * 31) + lineSpan.Span.GetHashCode();
            hash = (hash * 31) + (path is null ? 0 : StringComparer.Ordinal.GetHashCode(path));
            return hash;
        }
    }

    /// <summary>
    /// Compares two diagnostic lists structurally so empty or identical diagnostic sets cache cleanly.
    /// </summary>
    /// <param name="left">The first diagnostic list.</param>
    /// <param name="right">The second diagnostic list.</param>
    /// <returns><see langword="true"/> when both contain equivalent diagnostics in order.</returns>
    public static bool DiagnosticsEqual(IReadOnlyList<Diagnostic>? left, IReadOnlyList<Diagnostic>? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        var leftCount = left?.Count ?? 0;
        var rightCount = right?.Count ?? 0;
        if (leftCount != rightCount)
        {
            return false;
        }

        if (leftCount == 0)
        {
            return true;
        }

        for (var i = 0; i < leftCount; i++)
        {
            var a = left![i];
            var b = right![i];
            if (!ReferenceEquals(a, b)
                && (!string.Equals(a.Id, b.Id, StringComparison.Ordinal)
                    || a.Severity != b.Severity
                    || !LocationEquals(a.Location, b.Location)
                    || !string.Equals(a.GetMessage(), b.GetMessage(), StringComparison.Ordinal)))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Computes an order-sensitive hash code for a diagnostic list.
    /// </summary>
    /// <param name="diagnostics">The diagnostics to hash.</param>
    /// <returns>The structural hash code.</returns>
    public static int DiagnosticsHashCode(IReadOnlyList<Diagnostic>? diagnostics)
    {
        var count = diagnostics?.Count ?? 0;
        if (count == 0)
        {
            return 0;
        }

        unchecked
        {
            var hash = 17 + count;
            for (var i = 0; i < count; i++)
            {
                var d = diagnostics![i];
                hash = (hash * 31) + StringComparer.Ordinal.GetHashCode(d.Id);
                hash = (hash * 31) + (int)d.Severity;
                hash = (hash * 31) + LocationHashCode(d.Location);
            }

            return hash;
        }
    }
}
