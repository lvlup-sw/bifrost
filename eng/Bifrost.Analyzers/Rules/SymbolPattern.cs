// =============================================================================
// <copyright file="SymbolPattern.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// One exact symbol named in <c>scopes.json</c>: either a type (<c>Npgsql.NpgsqlCommand</c>),
/// which restricts its construction and every member, or a member of a type
/// (<c>System.DateTime.UtcNow</c>), which restricts every overload of that member.
/// Matching is by symbol identity through overrides, never by a simple name.
/// </summary>
internal sealed class SymbolPattern
{
    private SymbolPattern(string text, ImmutableArray<INamedTypeSymbol> types, string? member)
    {
        this.Text = text;
        this.Types = types;
        this.Member = member;
    }

    /// <summary>Gets the text from the scope file.</summary>
    public string Text { get; }

    /// <summary>Gets the restricted types; more than one when assemblies share a metadata name.</summary>
    public ImmutableArray<INamedTypeSymbol> Types { get; }

    /// <summary>Gets the restricted member name, or <see langword="null"/> for the whole type.</summary>
    public string? Member { get; }

    /// <summary>Resolves a scope entry against a compilation.</summary>
    /// <param name="compilation">The compilation.</param>
    /// <param name="text">The scope entry.</param>
    /// <returns>The pattern, or <see langword="null"/> when the compilation does not see the symbol.</returns>
    public static SymbolPattern? Resolve(Compilation compilation, string text)
    {
        var whole = compilation.GetTypesByMetadataName(text);
        if (!whole.IsEmpty)
        {
            return new SymbolPattern(text, whole, null);
        }

        var dot = text.LastIndexOf('.');
        if (dot <= 0 || dot == text.Length - 1)
        {
            return null;
        }

        var types = compilation.GetTypesByMetadataName(text.Substring(0, dot));
        var member = text.Substring(dot + 1);
        types = types.Where(type => !type.GetMembers(member).IsEmpty).ToImmutableArray();
        return types.IsEmpty ? null : new SymbolPattern(text, types, member);
    }

    /// <summary>Resolves every entry that the compilation can see.</summary>
    /// <param name="compilation">The compilation.</param>
    /// <param name="texts">The scope entries.</param>
    /// <returns>The resolved patterns.</returns>
    public static ImmutableArray<SymbolPattern> ResolveAll(Compilation compilation, IEnumerable<string> texts) =>
        texts.Select(text => Resolve(compilation, text)).Where(pattern => pattern is not null).Select(pattern => pattern!).ToImmutableArray();

    /// <summary>Tells whether a referenced symbol is the restricted symbol.</summary>
    /// <param name="symbol">A method, constructor, property or field that an operation uses.</param>
    /// <returns><see langword="true"/> when it, or a member it overrides, is restricted.</returns>
    public bool Matches(ISymbol symbol)
    {
        for (var current = symbol; current is not null; current = Overridden(current))
        {
            if (this.MatchesOne(current))
            {
                return true;
            }
        }

        return false;
    }

    private static ISymbol? Overridden(ISymbol symbol) => symbol switch
    {
        IMethodSymbol method => method.OverriddenMethod,
        IPropertySymbol property => property.OverriddenProperty,
        IEventSymbol @event => @event.OverriddenEvent,
        _ => null,
    };

    private bool MatchesOne(ISymbol symbol)
    {
        var owner = symbol.ContainingType?.OriginalDefinition;
        if (owner is null || !this.Types.Any(type => SymbolEqualityComparer.Default.Equals(type, owner)))
        {
            return false;
        }

        if (this.Member is null)
        {
            return true;
        }

        var name = symbol is IMethodSymbol { AssociatedSymbol: { } associated } ? associated.Name : symbol.Name;
        return name == this.Member;
    }
}
