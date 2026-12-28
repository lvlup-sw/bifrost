// =============================================================================
// <copyright file="BitsetAndGraphWalkCollection.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Analyzers.Rules;

/// <summary>How a collection type takes part in a graph walk.</summary>
internal enum BitsetAndGraphWalkCollection
{
    /// <summary>The type is neither a set nor a dictionary.</summary>
    None,

    /// <summary>The type is a mutable or immutable set, so <c>Add</c> both tests and marks a member.</summary>
    Set,

    /// <summary>The type is a mutable or immutable dictionary, which is a visited map only when it is tested and written.</summary>
    Dictionary,
}
