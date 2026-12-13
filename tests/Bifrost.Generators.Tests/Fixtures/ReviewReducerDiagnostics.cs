// -----------------------------------------------------------------------
// <copyright file="ReviewReducerDiagnostics.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;

namespace Bifrost.Generators.Tests;

/// <summary>
/// Removes the BF113 review-reducer warning from a generator run.
/// The fixture catalogs pin portable graphs that predate BF113, and an added reducer would change those pinned bytes.
/// The tests that own BF113 read the unfiltered diagnostics.
/// </summary>
internal static class ReviewReducerDiagnostics
{
    /// <summary>The id of the warning for a dispatch that suspends for review with no reducer.</summary>
    internal const string Id = "BF113";

    /// <summary>Returns the diagnostics without the BF113 review-reducer warning.</summary>
    /// <param name="diagnostics">The generator diagnostics.</param>
    /// <returns>The diagnostics other than BF113.</returns>
    internal static ImmutableArray<Diagnostic> ExceptReviewReducers(this ImmutableArray<Diagnostic> diagnostics) =>
        diagnostics.RemoveAll(diagnostic => diagnostic.Id == Id);
}
