// -----------------------------------------------------------------------
// <copyright file="StateReducerDiagnostics.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

namespace Strategos.Generators.Diagnostics;

/// <summary>
/// Defines diagnostic descriptors for the state reducer source generator.
/// </summary>
internal static class StateReducerDiagnostics
{
    /// <summary>
    /// Diagnostic category for all state reducer generator diagnostics.
    /// </summary>
    public const string Category = "Strategos.StateReducer";

    /// <summary>
    /// AGSR001: [Append] attribute applied to non-collection property.
    /// </summary>
    /// <remarks>
    /// Reported when the [Append] attribute is applied to a property that is not a collection type.
    /// </remarks>
    public static readonly DiagnosticDescriptor AppendOnNonCollection = new(
        id: "AGSR001",
        title: "Append attribute on non-collection property",
        messageFormat: "Property '{0}' has [Append] attribute but type '{1}' does not implement IEnumerable<T>",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "The [Append] attribute can only be applied to properties that implement IEnumerable<T>, such as IReadOnlyList<T>, List<T>, or arrays.");

    /// <summary>
    /// AGSR002: [Merge] attribute applied to non-dictionary property.
    /// </summary>
    /// <remarks>
    /// Reported when the [Merge] attribute is applied to a property that is not a dictionary type.
    /// </remarks>
    public static readonly DiagnosticDescriptor MergeOnNonDictionary = new(
        id: "AGSR002",
        title: "Merge attribute on non-dictionary property",
        messageFormat: "Property '{0}' has [Merge] attribute but type '{1}' is not a dictionary type",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true,
        description: "The [Merge] attribute can only be applied to properties that implement IReadOnlyDictionary<TKey, TValue> or IDictionary<TKey, TValue>.");

    /// <summary>
    /// AGSR003: [Append] attribute applied to a concrete mutable collection property.
    /// </summary>
    /// <remarks>
    /// Informational diagnostic nudging [Append] properties toward read-only or immutable list contracts so the reducer can use persistent structural sharing instead of O(N) defensive copies.
    /// </remarks>
    public static readonly DiagnosticDescriptor AppendOnMutableCollection = new(
        id: "AGSR003",
        title: "Prefer read-only or immutable collection for [Append] property",
        messageFormat: "Property '{0}' uses mutable collection type '{1}' with [Append], which requires O(N) defensive copying; prefer IReadOnlyList<T> or ImmutableList<T> for persistent structural sharing",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Info,
        isEnabledByDefault: true,
        description: "Concrete mutable collection types such as List<T> and T[] force defensive copying on every state reduction. Declare IReadOnlyList<T>, IEnumerable<T>, or ImmutableList<T> to enable persistent structural sharing.");

    /// <summary>
    /// AGSR004: [Merge] attribute applied to a mutable dictionary property.
    /// </summary>
    /// <remarks>
    /// Informational diagnostic nudging [Merge] properties toward read-only or immutable dictionary contracts so the reducer can use structural sharing.
    /// </remarks>
    public static readonly DiagnosticDescriptor MergeOnMutableDictionary = new(
        id: "AGSR004",
        title: "Prefer read-only or immutable dictionary for [Merge] property",
        messageFormat: "Property '{0}' uses mutable dictionary type '{1}' with [Merge]; prefer IReadOnlyDictionary<TKey, TValue> or ImmutableDictionary<TKey, TValue> for structural sharing",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Info,
        isEnabledByDefault: true,
        description: "Mutable dictionary types such as Dictionary<TKey, TValue> and IDictionary<TKey, TValue> prevent immutable contract guarantees or require defensive copying. Declare IReadOnlyDictionary<TKey, TValue> or ImmutableDictionary<TKey, TValue>.");
}
