// =============================================================================
// <copyright file="BitsetAndGraphWalkScope.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The state of BFI024 for one compilation: the owners and model types of the scope file, the well-known framework
/// types, and a cache of the model type that each type reaches. The rule resolves every name once here, so its
/// syntax callback compares symbols and never looks a name up.
/// </summary>
internal sealed class BitsetAndGraphWalkScope
{
    private const string NoModel = "";
    private const int MaxReachDepth = 4;
    private const string IntrinsicsNamespace = "System.Runtime.Intrinsics";

    private readonly HashSet<string> models;
    private readonly HashSet<string> modelSimpleNames = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<ITypeSymbol, string> reached = new(SymbolEqualityComparer.Default);
    private readonly Func<ITypeSymbol, string> reach;
    private readonly INamedTypeSymbol? bitOperations;
    private readonly INamedTypeSymbol? interlocked;
    private readonly INamedTypeSymbol? queue;
    private readonly INamedTypeSymbol? stack;
    private readonly INamedTypeSymbol? list;
    private readonly INamedTypeSymbol? set;
    private readonly INamedTypeSymbol? immutableSet;
    private readonly INamedTypeSymbol? dictionary;
    private readonly INamedTypeSymbol? immutableDictionary;

    /// <summary>Initializes a new instance of the <see cref="BitsetAndGraphWalkScope"/> class.</summary>
    /// <param name="scope">The rule scope.</param>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="bitsetOwners">The types that may hold a bit-scan loop.</param>
    /// <param name="graphWalkOwners">The types that may hold a model graph walk.</param>
    /// <param name="modelTypes">The graph and syntax model types.</param>
    /// <param name="bitsetEntryPoint">The entry point that a bit-scan diagnostic names.</param>
    /// <param name="graphWalkEntryPoint">The entry point that a graph walk diagnostic names.</param>
    public BitsetAndGraphWalkScope(
        RuleScope scope,
        BfiSymbolCache symbols,
        RuleReporter reporter,
        ImmutableArray<string> bitsetOwners,
        ImmutableArray<string> graphWalkOwners,
        ImmutableArray<string> modelTypes,
        string? bitsetEntryPoint,
        string? graphWalkEntryPoint)
    {
        this.Reporter = reporter;
        this.BitsetOwners = new HashSet<string>(bitsetOwners, StringComparer.Ordinal);
        this.GraphWalkOwners = new HashSet<string>(graphWalkOwners, StringComparer.Ordinal);
        this.BitsetEntryPoint = bitsetEntryPoint ?? scope.EntryPoint;
        this.GraphWalkEntryPoint = graphWalkEntryPoint ?? scope.EntryPoint;
        this.models = new HashSet<string>(modelTypes, StringComparer.Ordinal);
        foreach (var name in modelTypes)
        {
            this.modelSimpleNames.Add(name.Substring(name.LastIndexOfAny(['.', '+']) + 1));
        }

        this.reach = type => this.Reach(type, 0) ?? NoModel;
        this.bitOperations = symbols.Type("System.Numerics.BitOperations");
        this.interlocked = symbols.Type("System.Threading.Interlocked");
        this.queue = symbols.Type("System.Collections.Generic.Queue`1");
        this.stack = symbols.Type("System.Collections.Generic.Stack`1");
        this.list = symbols.Type("System.Collections.Generic.List`1");
        this.set = symbols.Type("System.Collections.Generic.ISet`1");
        this.immutableSet = symbols.Type("System.Collections.Immutable.IImmutableSet`1");
        this.dictionary = symbols.Type("System.Collections.Generic.IDictionary`2");
        this.immutableDictionary = symbols.Type("System.Collections.Immutable.IImmutableDictionary`2");
    }

    /// <summary>Gets the reporter.</summary>
    public RuleReporter Reporter { get; }

    /// <summary>Gets the types that may hold a bit-scan loop.</summary>
    public HashSet<string> BitsetOwners { get; }

    /// <summary>Gets the types that may hold a model graph walk.</summary>
    public HashSet<string> GraphWalkOwners { get; }

    /// <summary>Gets the entry point that a bit-scan diagnostic names.</summary>
    public string BitsetEntryPoint { get; }

    /// <summary>Gets the entry point that a graph walk diagnostic names.</summary>
    public string GraphWalkEntryPoint { get; }

    /// <summary>
    /// Tells whether a method is an integer bit scan: a static <c>TrailingZeroCount</c>, <c>LeadingZeroCount</c> or
    /// <c>Log2</c> of <c>System.Numerics.BitOperations</c>, of an integer type or its generic math interface, or of a
    /// hardware intrinsic class. The caller has matched the name already.
    /// </summary>
    /// <param name="method">The called method.</param>
    /// <returns><see langword="true"/> for a bit scan.</returns>
    public bool IsBitScan(IMethodSymbol method)
    {
        if (!method.IsStatic || method.ContainingType is not { } type)
        {
            return false;
        }

        if (this.bitOperations is not null && SymbolEqualityComparer.Default.Equals(type, this.bitOperations))
        {
            return true;
        }

        var space = type.ContainingNamespace?.ToDisplayString() ?? string.Empty;
        return space switch
        {
            "System" => IsInteger(type),
            "System.Numerics" => type.MetadataName is "BitOperations" or "IBinaryInteger`1" or "IBinaryNumber`1",
            _ => space.StartsWith(IntrinsicsNamespace, StringComparison.Ordinal),
        };
    }

    /// <summary>Tells whether a method is <c>System.Threading.Interlocked.CompareExchange</c>.</summary>
    /// <param name="method">The called method.</param>
    /// <returns><see langword="true"/> for the compare-and-swap.</returns>
    public bool IsCompareExchange(IMethodSymbol method) =>
        this.interlocked is not null && SymbolEqualityComparer.Default.Equals(method.ContainingType, this.interlocked);

    /// <summary>Tells whether a type is <c>Queue&lt;T&gt;</c> or <c>Stack&lt;T&gt;</c>.</summary>
    /// <param name="type">The type that declares the removing method.</param>
    /// <returns><see langword="true"/> for a queue or a stack.</returns>
    public bool IsQueueOrStack(INamedTypeSymbol? type) =>
        BfiSymbolCache.IsOriginal(type, this.queue) || BfiSymbolCache.IsOriginal(type, this.stack);

    /// <summary>Tells whether a type is <c>List&lt;T&gt;</c>.</summary>
    /// <param name="type">The type that declares the method.</param>
    /// <returns><see langword="true"/> for a list.</returns>
    public bool IsList(INamedTypeSymbol? type) => BfiSymbolCache.IsOriginal(type, this.list);

    /// <summary>
    /// Classifies a type as a set (it is or implements <c>ISet&lt;T&gt;</c> or <c>IImmutableSet&lt;T&gt;</c>), a
    /// dictionary (<c>IDictionary&lt;TKey, TValue&gt;</c> or <c>IImmutableDictionary&lt;TKey, TValue&gt;</c>) or
    /// neither. A frozen collection is neither: it cannot record a visit.
    /// </summary>
    /// <param name="type">The static type of a receiver or a parameter.</param>
    /// <returns>The kind.</returns>
    public BitsetAndGraphWalkCollection Membership(ITypeSymbol? type)
    {
        if (type is not INamedTypeSymbol named || IsFrozen(named))
        {
            return BitsetAndGraphWalkCollection.None;
        }

        if (this.IsOrImplements(named, this.set) || this.IsOrImplements(named, this.immutableSet))
        {
            return BitsetAndGraphWalkCollection.Set;
        }

        return this.IsOrImplements(named, this.dictionary) || this.IsOrImplements(named, this.immutableDictionary)
            ? BitsetAndGraphWalkCollection.Dictionary
            : BitsetAndGraphWalkCollection.None;
    }

    /// <summary>
    /// Finds the model type that a type reaches. A type reaches a model type when it is one, implements or derives
    /// from one, or carries one as an array element, a tuple component, a type argument or a type parameter
    /// constraint, up to four levels deep.
    /// </summary>
    /// <param name="type">The type of an expression or a declared variable.</param>
    /// <returns>The simple name of the model type, or <see langword="null"/>.</returns>
    public string? Model(ITypeSymbol? type)
    {
        if (type is null)
        {
            return null;
        }

        var found = this.reached.GetOrAdd(type, this.reach);
        return found.Length == 0 ? null : found;
    }

    private static bool IsInteger(INamedTypeSymbol type) =>
        type.SpecialType is SpecialType.System_Byte or SpecialType.System_SByte
            or SpecialType.System_Int16 or SpecialType.System_UInt16
            or SpecialType.System_Int32 or SpecialType.System_UInt32
            or SpecialType.System_Int64 or SpecialType.System_UInt64
            or SpecialType.System_IntPtr or SpecialType.System_UIntPtr
        || type.MetadataName is "Int128" or "UInt128";

    private static bool IsFrozen(INamedTypeSymbol type) =>
        type.ContainingNamespace is { Name: "Frozen", ContainingNamespace.Name: "Collections" };

    private bool IsOrImplements(INamedTypeSymbol type, INamedTypeSymbol? contract)
    {
        if (contract is null)
        {
            return false;
        }

        if (SymbolEqualityComparer.Default.Equals(type.OriginalDefinition, contract))
        {
            return true;
        }

        foreach (var implemented in type.AllInterfaces)
        {
            if (SymbolEqualityComparer.Default.Equals(implemented.OriginalDefinition, contract))
            {
                return true;
            }
        }

        return false;
    }

    private string? Reach(ITypeSymbol type, int depth)
    {
        if (depth > MaxReachDepth)
        {
            return null;
        }

        return type switch
        {
            IArrayTypeSymbol array => this.Reach(array.ElementType, depth + 1),
            ITypeParameterSymbol parameter => this.ReachAny(parameter.ConstraintTypes, depth + 1),
            INamedTypeSymbol named => this.Direct(named) ?? this.ReachAny(named.TypeArguments, depth + 1),
            _ => null,
        };
    }

    private string? ReachAny(ImmutableArray<ITypeSymbol> types, int depth)
    {
        foreach (var type in types)
        {
            if (this.Reach(type, depth) is { } found)
            {
                return found;
            }
        }

        return null;
    }

    private string? Direct(INamedTypeSymbol type)
    {
        for (var current = type; current is not null; current = current.BaseType)
        {
            if (this.IsModel(current))
            {
                return current.Name;
            }
        }

        foreach (var implemented in type.AllInterfaces)
        {
            if (this.IsModel(implemented))
            {
                return implemented.Name;
            }
        }

        return null;
    }

    private bool IsModel(INamedTypeSymbol type) =>
        this.modelSimpleNames.Contains(type.MetadataName) && this.models.Contains(TypeNames.FullName(type));
}
