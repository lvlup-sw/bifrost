// =============================================================================
// <copyright file="CanonicalJsonBufferTypes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Immutable;
using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The well-known types of BFI022, resolved once for a compilation. A type that several referenced assemblies
/// declare resolves to each declaration, so a check never turns off because a name is ambiguous. A type that no
/// reference declares resolves to nothing and matches nothing.
/// </summary>
internal sealed class CanonicalJsonBufferTypes
{
    private const int MaxTypeDepth = 4;

    private readonly ImmutableArray<INamedTypeSymbol> writer;
    private readonly ImmutableArray<INamedTypeSymbol> element;
    private readonly ImmutableArray<INamedTypeSymbol> property;
    private readonly ImmutableArray<INamedTypeSymbol> objectEnumerator;
    private readonly ImmutableArray<INamedTypeSymbol> document;
    private readonly ImmutableArray<INamedTypeSymbol> bufferWriter;
    private readonly ImmutableArray<INamedTypeSymbol> threadStatic;
    private readonly ImmutableArray<INamedTypeSymbol> threadLocal;
    private readonly ImmutableArray<INamedTypeSymbol> serializerOptions;
    private readonly ImmutableArray<INamedTypeSymbol> serializerContext;
    private readonly ImmutableArray<INamedTypeSymbol> reader;
    private readonly ImmutableArray<INamedTypeSymbol> jsonMarshal;

    /// <summary>Initializes a new instance of the <see cref="CanonicalJsonBufferTypes"/> class.</summary>
    /// <param name="symbols">The shared symbol cache of the compilation.</param>
    public CanonicalJsonBufferTypes(BfiSymbolCache symbols)
    {
        this.writer = symbols.GetTypesByMetadataName("System.Text.Json.Utf8JsonWriter");
        this.element = symbols.GetTypesByMetadataName("System.Text.Json.JsonElement");
        this.property = symbols.GetTypesByMetadataName("System.Text.Json.JsonProperty");
        this.objectEnumerator = symbols.GetTypesByMetadataName("System.Text.Json.JsonElement+ObjectEnumerator");
        this.document = symbols.GetTypesByMetadataName("System.Text.Json.JsonDocument");
        this.bufferWriter = symbols.GetTypesByMetadataName("System.Buffers.IBufferWriter`1");
        this.threadStatic = symbols.GetTypesByMetadataName("System.ThreadStaticAttribute");
        this.threadLocal = symbols.GetTypesByMetadataName("System.Threading.ThreadLocal`1");
        this.serializerOptions = symbols.GetTypesByMetadataName("System.Text.Json.JsonSerializerOptions");
        this.serializerContext = symbols.GetTypesByMetadataName("System.Text.Json.Serialization.JsonSerializerContext");
        this.reader = symbols.GetTypesByMetadataName("System.Text.Json.Utf8JsonReader");
        this.jsonMarshal = symbols.GetTypesByMetadataName("System.Runtime.InteropServices.JsonMarshal");
    }

    /// <summary>Gets a value indicating whether the compilation can see <c>System.Text.Json</c> at all.</summary>
    public bool HasJson => !this.writer.IsEmpty || !this.element.IsEmpty || !this.serializerOptions.IsEmpty;

    /// <summary>Tells whether a type is <c>Utf8JsonWriter</c>.</summary>
    /// <param name="type">The type.</param>
    /// <returns><see langword="true"/> when it is.</returns>
    public bool IsWriter(ITypeSymbol? type) => Is(this.writer, type);

    /// <summary>Tells whether a type is <c>Utf8JsonReader</c>.</summary>
    /// <param name="type">The type.</param>
    /// <returns><see langword="true"/> when it is.</returns>
    public bool IsReader(ITypeSymbol? type) => Is(this.reader, type);

    /// <summary>Tells whether a type is <c>JsonMarshal</c>.</summary>
    /// <param name="type">The type.</param>
    /// <returns><see langword="true"/> when it is.</returns>
    public bool IsJsonMarshal(ITypeSymbol? type) => Is(this.jsonMarshal, type);

    /// <summary>Tells whether a type is <c>JsonSerializerOptions</c>.</summary>
    /// <param name="type">The type.</param>
    /// <returns><see langword="true"/> when it is.</returns>
    public bool IsSerializerOptions(ITypeSymbol? type) => Is(this.serializerOptions, type);

    /// <summary>Tells whether a type derives from <c>System.Text.Json.Serialization.JsonSerializerContext</c>.</summary>
    /// <param name="type">The type.</param>
    /// <returns><see langword="true"/> when it does.</returns>
    public bool IsSerializerContext(INamedTypeSymbol? type)
    {
        for (var current = type?.BaseType; current is not null; current = current.BaseType)
        {
            if (Is(this.serializerContext, current))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Tells whether a type is <c>JsonElement</c>.</summary>
    /// <param name="type">The type.</param>
    /// <returns><see langword="true"/> when it is.</returns>
    public bool IsElement(ITypeSymbol? type) => Is(this.element, type);

    /// <summary>Tells whether a type is <c>JsonProperty</c>.</summary>
    /// <param name="type">The type.</param>
    /// <returns><see langword="true"/> when it is.</returns>
    public bool IsProperty(ITypeSymbol? type) => Is(this.property, type);

    /// <summary>Tells whether a type is <c>JsonDocument</c>.</summary>
    /// <param name="type">The type.</param>
    /// <returns><see langword="true"/> when it is.</returns>
    public bool IsDocument(ITypeSymbol? type) => Is(this.document, type);

    /// <summary>Tells whether a type is <c>ThreadLocal&lt;T&gt;</c>.</summary>
    /// <param name="type">The type.</param>
    /// <returns><see langword="true"/> when it is.</returns>
    public bool IsThreadLocal(ITypeSymbol? type) => Is(this.threadLocal, type);

    /// <summary>Tells whether a symbol carries <c>[ThreadStatic]</c>.</summary>
    /// <param name="symbol">The field.</param>
    /// <returns><see langword="true"/> when it does.</returns>
    public bool HasThreadStatic(ISymbol symbol)
    {
        foreach (var attribute in symbol.GetAttributes())
        {
            if (Is(this.threadStatic, attribute.AttributeClass))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Tells whether a type is a sequence of JSON object properties by its declaration: <c>JsonProperty</c> itself,
    /// <c>JsonElement.ObjectEnumerator</c>, an array of either, or a generic type with such a type argument, such as
    /// <c>List&lt;JsonProperty&gt;</c>, <c>Span&lt;JsonProperty&gt;</c> or <c>Comparison&lt;JsonProperty&gt;</c>.
    /// </summary>
    /// <param name="type">The type of an expression.</param>
    /// <returns><see langword="true"/> when the type mentions a JSON object property.</returns>
    public bool MentionsProperty(ITypeSymbol? type) => this.MentionsProperty(type, 0);

    /// <summary>
    /// Finds the JSON or byte buffer writer that a field type holds: <c>Utf8JsonWriter</c>, an implementation of
    /// <c>IBufferWriter&lt;byte&gt;</c>, an array or a generic type over one (a tuple, <c>ThreadLocal&lt;T&gt;</c>,
    /// <c>Stack&lt;T&gt;</c>), or, when <paramref name="source"/> is given, a type of that assembly with an instance
    /// field of one. The last case is the holder class that a thread-static cache often wraps its writer in.
    /// </summary>
    /// <param name="type">The field type.</param>
    /// <param name="source">The assembly whose own types are opened one level, or <see langword="null"/>.</param>
    /// <returns>The writer type, or <see langword="null"/>.</returns>
    public ITypeSymbol? CarriedWriter(ITypeSymbol? type, IAssemblySymbol? source) => this.CarriedWriter(type, source, 0);

    private static bool Is(ImmutableArray<INamedTypeSymbol> known, ITypeSymbol? type)
    {
        if (type is not INamedTypeSymbol named)
        {
            return false;
        }

        foreach (var candidate in known)
        {
            if (SymbolEqualityComparer.Default.Equals(candidate, named.OriginalDefinition))
            {
                return true;
            }
        }

        return false;
    }

    private bool MentionsProperty(ITypeSymbol? type, int depth)
    {
        if (type is IArrayTypeSymbol array)
        {
            return this.MentionsProperty(array.ElementType, depth + 1);
        }

        if (type is not INamedTypeSymbol named || depth > MaxTypeDepth)
        {
            return false;
        }

        if (Is(this.property, named) || Is(this.objectEnumerator, named))
        {
            return true;
        }

        foreach (var argument in named.TypeArguments)
        {
            if (this.MentionsProperty(argument, depth + 1))
            {
                return true;
            }
        }

        return false;
    }

    private ITypeSymbol? CarriedWriter(ITypeSymbol? type, IAssemblySymbol? source, int depth)
    {
        if (type is IArrayTypeSymbol array)
        {
            return this.CarriedWriter(array.ElementType, source, depth + 1);
        }

        if (type is not INamedTypeSymbol named || depth > MaxTypeDepth)
        {
            return null;
        }

        if (Is(this.writer, named) || this.IsByteBufferWriter(named))
        {
            return named;
        }

        foreach (var argument in named.TypeArguments)
        {
            if (this.CarriedWriter(argument, source, depth + 1) is { } carried)
            {
                return carried;
            }
        }

        return SymbolEqualityComparer.Default.Equals(named.ContainingAssembly, source) ? this.HeldWriter(named, depth) : null;
    }

    private ITypeSymbol? HeldWriter(INamedTypeSymbol holder, int depth)
    {
        foreach (var member in holder.GetMembers())
        {
            if (member is IFieldSymbol { IsStatic: false } held && this.CarriedWriter(held.Type, null, depth + 1) is { } carried)
            {
                return carried;
            }
        }

        return null;
    }

    private bool IsByteBufferWriter(INamedTypeSymbol type)
    {
        if (this.IsByteBufferWriterInterface(type))
        {
            return true;
        }

        foreach (var implemented in type.AllInterfaces)
        {
            if (this.IsByteBufferWriterInterface(implemented))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsByteBufferWriterInterface(INamedTypeSymbol type) =>
        type.TypeArguments.Length == 1
        && type.TypeArguments[0].SpecialType == SpecialType.System_Byte
        && Is(this.bufferWriter, type);
}
