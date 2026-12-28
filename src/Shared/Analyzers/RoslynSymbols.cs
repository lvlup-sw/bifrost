// =============================================================================
// <copyright file="RoslynSymbols.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Immutable;
using System.Threading;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Shared;

/// <summary>
/// Canonical Roslyn <see cref="ISymbol"/>, <see cref="ITypeSymbol"/>, and <see cref="AttributeData"/>
/// inspection helpers (BFI025). Eliminates out-of-range <c>symbol.Locations[0]</c> accesses, partial
/// <see cref="Nullable{T}"/> unwrapping, and unchecked <see cref="TypedConstantKind.Error"/> reads.
/// </summary>
internal static class RoslynSymbols
{
    private static readonly SymbolDisplayFormat MetadataFullNameFormat = new(
        globalNamespaceStyle: SymbolDisplayGlobalNamespaceStyle.Omitted,
        typeQualificationStyle: SymbolDisplayTypeQualificationStyle.NameAndContainingTypesAndNamespaces,
        genericsOptions: SymbolDisplayGenericsOptions.None);

    /// <summary>
    /// Returns the first source <see cref="Location"/> declared on <paramref name="symbol"/>,
    /// or <see cref="Location.None"/> when the symbol originates from metadata or has no locations.
    /// </summary>
    /// <param name="symbol">The symbol to inspect.</param>
    /// <returns>A safe source <see cref="Location"/> or <see cref="Location.None"/>.</returns>
    public static Location SourceLocationOrNone(ISymbol? symbol)
    {
        if (symbol is null)
        {
            return Location.None;
        }

        ImmutableArray<Location> locations = symbol.Locations;
        for (int i = 0; i < locations.Length; i++)
        {
            Location candidate = locations[i];
            if (candidate.IsInSource)
            {
                return candidate;
            }
        }

        return Location.None;
    }

    /// <summary>Attempts to resolve the first syntax declaration of type <typeparamref name="TSyntax"/> on <paramref name="symbol"/>.</summary>
    /// <typeparam name="TSyntax">The expected syntax node type.</typeparam>
    /// <param name="symbol">The symbol to inspect.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <param name="syntax">Receives the resolved syntax node when found.</param>
    /// <returns><see langword="true"/> when a matching syntax declaration exists; otherwise <see langword="false"/>.</returns>
    public static bool TryGetFirstSyntax<TSyntax>(
        ISymbol? symbol,
        CancellationToken cancellationToken,
        out TSyntax syntax)
        where TSyntax : SyntaxNode
    {
        syntax = null!;
        if (symbol is null)
        {
            return false;
        }

        ImmutableArray<SyntaxReference> references = symbol.DeclaringSyntaxReferences;
        for (int i = 0; i < references.Length; i++)
        {
            if (references[i].GetSyntax(cancellationToken) is TSyntax matched)
            {
                syntax = matched;
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Unwraps <see cref="Nullable{T}"/> value types and clears reference-type nullable annotations
    /// to obtain the underlying non-nullable <see cref="ITypeSymbol"/>.
    /// </summary>
    /// <param name="type">The type symbol to unwrap.</param>
    /// <returns>The unwrapped underlying type symbol, or <see langword="null"/>.</returns>
    public static ITypeSymbol? UnwrapNullable(ITypeSymbol? type)
    {
        if (type is null)
        {
            return null;
        }

        if (type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T, TypeArguments.Length: 1 } nullableValue)
        {
            return nullableValue.TypeArguments[0];
        }

        return type.WithNullableAnnotation(NullableAnnotation.NotAnnotated);
    }

    /// <summary>Determines whether <paramref name="type"/> matches <paramref name="fullMetadataName"/> (without generic arity suffix).</summary>
    /// <param name="type">The type symbol to check.</param>
    /// <param name="fullMetadataName">The fully qualified dot-separated type name (e.g. <c>Bifrost.Conventions.ResourcePrimitiveAttribute</c>).</param>
    /// <returns><see langword="true"/> when the type's full display name matches; otherwise <see langword="false"/>.</returns>
    public static bool HasFullName(ITypeSymbol? type, string fullMetadataName)
    {
        if (type is null || string.IsNullOrEmpty(fullMetadataName))
        {
            return false;
        }

        return string.Equals(type.ToDisplayString(MetadataFullNameFormat), fullMetadataName, StringComparison.Ordinal);
    }

    /// <summary>Determines whether <paramref name="symbol"/> carries an attribute with <paramref name="attributeFullName"/>.</summary>
    /// <param name="symbol">The target symbol.</param>
    /// <param name="attributeFullName">The fully qualified attribute class name.</param>
    /// <returns><see langword="true"/> when present; otherwise <see langword="false"/>.</returns>
    public static bool HasAttribute(ISymbol? symbol, string attributeFullName) =>
        TryGetAttribute(symbol, attributeFullName, out _);

    /// <summary>Attempts to retrieve the first attribute on <paramref name="symbol"/> matching <paramref name="attributeFullName"/>.</summary>
    /// <param name="symbol">The target symbol.</param>
    /// <param name="attributeFullName">The fully qualified attribute class name.</param>
    /// <param name="attribute">Receives the matching <see cref="AttributeData"/>.</param>
    /// <returns><see langword="true"/> when found; otherwise <see langword="false"/>.</returns>
    public static bool TryGetAttribute(ISymbol? symbol, string attributeFullName, out AttributeData attribute)
    {
        attribute = null!;
        if (symbol is null)
        {
            return false;
        }

        ImmutableArray<AttributeData> attributes = symbol.GetAttributes();
        for (int i = 0; i < attributes.Length; i++)
        {
            AttributeData candidate = attributes[i];
            if (HasFullName(candidate.AttributeClass, attributeFullName))
            {
                attribute = candidate;
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Safely reads constructor argument <paramref name="index"/> from <paramref name="attribute"/>,
    /// returning <see langword="false"/> if out of range or <see cref="TypedConstantKind.Error"/>.
    /// </summary>
    /// <param name="attribute">The attribute data.</param>
    /// <param name="index">The zero-based constructor argument index.</param>
    /// <param name="value">Receives the non-error <see cref="TypedConstant"/>.</param>
    /// <returns><see langword="true"/> when a valid argument exists; otherwise <see langword="false"/>.</returns>
    public static bool TryGetConstructorArg(AttributeData? attribute, int index, out TypedConstant value)
    {
        value = default;
        if (attribute is null || index < 0)
        {
            return false;
        }

        ImmutableArray<TypedConstant> args = attribute.ConstructorArguments;
        if (index >= args.Length)
        {
            return false;
        }

        TypedConstant candidate = args[index];
        if (candidate.Kind == TypedConstantKind.Error)
        {
            return false;
        }

        value = candidate;
        return true;
    }

    /// <summary>
    /// Safely reads named argument <paramref name="argumentName"/> from <paramref name="attribute"/>,
    /// returning <see langword="false"/> when absent or <see cref="TypedConstantKind.Error"/>.
    /// </summary>
    /// <param name="attribute">The attribute data.</param>
    /// <param name="argumentName">The named property or field identifier.</param>
    /// <param name="value">Receives the non-error <see cref="TypedConstant"/>.</param>
    /// <returns><see langword="true"/> when a valid named argument exists; otherwise <see langword="false"/>.</returns>
    public static bool TryGetNamedArg(AttributeData? attribute, string argumentName, out TypedConstant value)
    {
        value = default;
        if (attribute is null || string.IsNullOrEmpty(argumentName))
        {
            return false;
        }

        var named = attribute.NamedArguments;
        for (int i = 0; i < named.Length; i++)
        {
            var entry = named[i];
            if (!string.Equals(entry.Key, argumentName, StringComparison.Ordinal))
            {
                continue;
            }

            if (entry.Value.Kind == TypedConstantKind.Error)
            {
                return false;
            }

            value = entry.Value;
            return true;
        }

        return false;
    }
}
