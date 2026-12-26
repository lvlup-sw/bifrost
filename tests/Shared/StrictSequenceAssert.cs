// =============================================================================
// <copyright file="StrictSequenceAssert.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Generic;
using System.Linq;

namespace Bifrost.Tests.Shared;

/// <summary>
/// Strict length-checked sequence comparison replacing raw <c>Enumerable.Zip</c> in tests
/// so truncated actual/expected sequences fail immediately instead of silently passing (DR-31, BFI013).
/// </summary>
internal static class StrictSequenceAssert
{
    /// <summary>
    /// Verifies that <paramref name="actual"/> and <paramref name="expected"/> have identical length
    /// and that every paired element satisfies <paramref name="assertPair"/>.
    /// </summary>
    /// <typeparam name="TExpected">The expected element type.</typeparam>
    /// <typeparam name="TActual">The actual element type.</typeparam>
    /// <param name="expected">The expected sequence.</param>
    /// <param name="actual">The actual sequence.</param>
    /// <param name="assertPair">Element-wise assertion invoked with `(index, expectedItem, actualItem)`.</param>
    public static void Equal<TExpected, TActual>(
        IEnumerable<TExpected> expected,
        IEnumerable<TActual> actual,
        Action<int, TExpected, TActual> assertPair)
    {
        ArgumentNullException.ThrowIfNull(expected);
        ArgumentNullException.ThrowIfNull(actual);
        ArgumentNullException.ThrowIfNull(assertPair);

        var expectedList = expected as IReadOnlyList<TExpected> ?? expected.ToList();
        var actualList = actual as IReadOnlyList<TActual> ?? actual.ToList();
        if (expectedList.Count != actualList.Count)
        {
            throw new InvalidOperationException(
                $"Sequence length mismatch: expected {expectedList.Count} item(s), got {actualList.Count}.");
        }

        for (var i = 0; i < expectedList.Count; i++)
        {
            assertPair(i, expectedList[i], actualList[i]);
        }
    }

    /// <summary>
    /// Verifies exact element-by-element equality between <paramref name="expected"/> and <paramref name="actual"/>.
    /// </summary>
    /// <typeparam name="T">The element type.</typeparam>
    /// <param name="expected">The expected sequence.</param>
    /// <param name="actual">The actual sequence.</param>
    /// <param name="comparer">Optional equality comparer.</param>
    public static void Equal<T>(
        IEnumerable<T> expected,
        IEnumerable<T> actual,
        IEqualityComparer<T>? comparer = null)
    {
        var eq = comparer ?? EqualityComparer<T>.Default;
        Equal(expected, actual, (index, exp, act) =>
        {
            if (!eq.Equals(exp, act))
            {
                throw new InvalidOperationException(
                    $"Sequence differs at index {index}: expected '{exp}', got '{act}'.");
            }
        });
    }
}
