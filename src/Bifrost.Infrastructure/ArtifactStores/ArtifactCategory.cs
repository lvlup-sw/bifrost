// =============================================================================
// <copyright file="ArtifactCategory.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Infrastructure.ArtifactStores;

/// <summary>
/// Validation for the caller-supplied category of an artifact store.
/// </summary>
/// <remarks>
/// A category becomes one segment of an artifact reference (a URI path segment or a directory name),
/// so it is limited to the RFC 3986 unreserved characters (ASCII letters, digits, <c>-</c>, <c>.</c>,
/// <c>_</c>, <c>~</c>) and may not be a dot segment. Such a value is never escaped, split, or
/// normalized by URI or path parsing, so the reference a store returns resolves to exactly the
/// artifact it stored.
/// </remarks>
internal static class ArtifactCategory
{
    /// <summary>
    /// Throws when <paramref name="category"/> is not a valid single-segment category.
    /// </summary>
    /// <param name="category">The caller-supplied category.</param>
    /// <param name="paramName">The parameter name reported in the exception.</param>
    /// <exception cref="ArgumentException">
    /// Thrown when <paramref name="category"/> is null, whitespace, or not a single unreserved segment.
    /// </exception>
    public static void ThrowIfInvalid(string category, string paramName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(category, paramName);

        if (!IsValid(category))
        {
            throw new ArgumentException(
                "Category must be a single segment of ASCII letters, digits, '-', '.', '_' or '~', and may not be '.' or '..'.",
                paramName);
        }
    }

    /// <summary>
    /// Determines whether <paramref name="category"/> is a valid single-segment category.
    /// </summary>
    /// <param name="category">The value to test.</param>
    /// <returns><see langword="true"/> when the value is a valid category.</returns>
    public static bool IsValid(string? category) =>
        category is not null && IsValid(category.AsSpan());

    /// <summary>
    /// Determines whether <paramref name="category"/> is a valid single-segment category.
    /// </summary>
    /// <param name="category">The value to test.</param>
    /// <returns><see langword="true"/> when the value is a valid category.</returns>
    public static bool IsValid(ReadOnlySpan<char> category)
    {
        if (category.IsEmpty || category is "." or "..")
        {
            return false;
        }

        foreach (var c in category)
        {
            if (!char.IsAsciiLetterOrDigit(c) && c is not ('-' or '.' or '_' or '~'))
            {
                return false;
            }
        }

        return true;
    }
}
