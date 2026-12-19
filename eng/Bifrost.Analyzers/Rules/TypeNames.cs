// =============================================================================
// <copyright file="TypeNames.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Linq;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Compares types with the fully qualified metadata names that <c>scopes.json</c> uses,
/// such as <c>Bifrost.Durable.Workflow.KernelStore</c> or <c>Outer+Nested</c>. A simple
/// class name never matches: an owner or a designated type is one exact type.
/// </summary>
internal static class TypeNames
{
    /// <summary>Builds the fully qualified metadata name of a type.</summary>
    /// <param name="type">The type.</param>
    /// <returns>The name, with <c>+</c> before a nested type.</returns>
    public static string FullName(INamedTypeSymbol type)
    {
        type = type.OriginalDefinition;
        if (type.ContainingType is { } outer)
        {
            return FullName(outer) + "+" + type.MetadataName;
        }

        var space = type.ContainingNamespace;
        return space is null || space.IsGlobalNamespace ? type.MetadataName : space.ToDisplayString() + "." + type.MetadataName;
    }

    /// <summary>Finds the first type, from the innermost out, that encloses a symbol and is in a set.</summary>
    /// <param name="symbol">The symbol that contains an operation, or a declared symbol.</param>
    /// <param name="names">The fully qualified metadata names.</param>
    /// <returns>The enclosing type in the set, or <see langword="null"/>.</returns>
    public static INamedTypeSymbol? EnclosingIn(ISymbol? symbol, ICollection<string> names)
    {
        if (names.Count == 0)
        {
            return null;
        }

        var type = symbol as INamedTypeSymbol ?? symbol?.ContainingType;
        for (; type is not null; type = type.ContainingType)
        {
            if (names.Contains(FullName(type)))
            {
                return type;
            }
        }

        return null;
    }

    /// <summary>Tells whether a type carries an attribute with a given metadata name.</summary>
    /// <param name="symbol">The symbol.</param>
    /// <param name="attributeName">The fully qualified metadata name of the attribute.</param>
    /// <returns>The attribute, or <see langword="null"/>.</returns>
    public static AttributeData? Attribute(ISymbol symbol, string attributeName) =>
        symbol.GetAttributes().FirstOrDefault(attribute => attribute.AttributeClass is { } type && FullName(type) == attributeName);
}
