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

    /// <summary>
    /// Tells whether <paramref name="metadataName"/> belongs to another project in <paramref name="scope"/> that
    /// <paramref name="compilation"/> neither builds nor references, matching the longest scoped project prefix so
    /// overlapping assembly names such as <c>Bifrost</c> and <c>Bifrost.Durable</c> never shadow each other.
    /// </summary>
    /// <param name="compilation">The active compilation.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="metadataName">The fully qualified metadata name.</param>
    /// <returns><see langword="true"/> when the type belongs to an unreferenced sibling project in the scope.</returns>
    public static bool BelongsToUnreferencedScopedProject(
        Compilation compilation,
        Bifrost.Analyzers.Configuration.RuleScope scope,
        string metadataName)
    {
        var ownerProject = FindOwningScopedProject(scope, metadataName);
        if (ownerProject is null)
        {
            return false;
        }

        return !string.Equals(ownerProject, compilation.AssemblyName, System.StringComparison.Ordinal)
            && !compilation.ReferencedAssemblyNames.Any(reference => string.Equals(reference.Name, ownerProject, System.StringComparison.Ordinal));
    }

    /// <summary>
    /// Tells whether <paramref name="metadataName"/> belongs to another project in <paramref name="scope"/> that
    /// <paramref name="compilation"/> either does not reference or references without <c>InternalsVisibleTo</c>,
    /// so internal types and members of that sibling project are stripped from its reference assembly and uncallable.
    /// </summary>
    /// <param name="compilation">The active compilation.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="metadataName">The fully qualified metadata name.</param>
    /// <returns><see langword="true"/> when the symbol cannot be resolved from <paramref name="compilation"/> because the sibling project is unreferenced or opaque.</returns>
    public static bool BelongsToUnreferencedOrOpaqueScopedProject(
        Compilation compilation,
        Bifrost.Analyzers.Configuration.RuleScope scope,
        string metadataName)
    {
        var ownerProject = FindOwningScopedProject(scope, metadataName);
        if (ownerProject is null || string.Equals(ownerProject, compilation.AssemblyName, System.StringComparison.Ordinal))
        {
            return false;
        }

        var referenced = compilation.SourceModule.ReferencedAssemblySymbols.FirstOrDefault(
            assembly => string.Equals(assembly.Name, ownerProject, System.StringComparison.Ordinal));
        return referenced is null || !referenced.GivesAccessTo(compilation.Assembly);
    }

    private static string? FindOwningScopedProject(
        Bifrost.Analyzers.Configuration.RuleScope scope,
        string metadataName)
    {
        var ownerProject = scope.Projects
            .Where(project => metadataName.StartsWith(project + ".", System.StringComparison.Ordinal))
            .OrderByDescending(project => project.Length)
            .FirstOrDefault();
        var lastDot = metadataName.LastIndexOf('.');
        if (ownerProject is not null || lastDot <= 0)
        {
            return ownerProject;
        }

        var typeNamespace = metadataName.Substring(0, lastDot);
        return scope.Projects
            .Where(project => project.StartsWith(typeNamespace + ".", System.StringComparison.Ordinal))
            .OrderByDescending(project => project.Length)
            .FirstOrDefault();
    }
}
