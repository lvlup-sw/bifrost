// =============================================================================
// <copyright file="SerializedContractWalker.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Serialization;

namespace Bifrost.Generators.Services;

/// <summary>Walks the declared JSON surface. Option-dependent members are checked against actual metadata at startup.</summary>
internal sealed class SerializedContractWalker(Compilation compilation)
{
    private readonly INamedTypeSymbol? ignore = compilation.GetTypeByMetadataName("System.Text.Json.Serialization.JsonIgnoreAttribute");
    private readonly INamedTypeSymbol? include = compilation.GetTypeByMetadataName("System.Text.Json.Serialization.JsonIncludeAttribute");
    private readonly INamedTypeSymbol? derived = compilation.GetTypeByMetadataName("System.Text.Json.Serialization.JsonDerivedTypeAttribute");

    private readonly INamedTypeSymbol? asyncEnumerable = compilation.GetTypeByMetadataName("System.Collections.Generic.IAsyncEnumerable`1");
    private readonly INamedTypeSymbol? memory = compilation.GetTypeByMetadataName("System.Memory`1");
    private readonly INamedTypeSymbol? readOnlyMemory = compilation.GetTypeByMetadataName("System.ReadOnlyMemory`1");

    internal ITypeSymbol? Unsupported { get; private set; }

    internal IEnumerable<INamedTypeSymbol> Walk(IEnumerable<ITypeSymbol> roots, INamedTypeSymbol union)
    {
        var visited = new HashSet<ITypeSymbol>(SymbolEqualityComparer.Default);
        var pending = new Queue<(ITypeSymbol Symbol, int Depth)>();
        foreach (var root in roots)
        {
            pending.Enqueue((root, 0));
        }

        while (pending.Count > 0)
        {
            var (symbol, depth) = pending.Dequeue();
            if (!visited.Add(symbol))
            {
                continue;
            }

            if (depth > 64 || visited.Count > 4096 || symbol.TypeKind is TypeKind.Pointer or TypeKind.FunctionPointer or TypeKind.TypeParameter)
            {
                Unsupported = symbol;
                yield break;
            }

            if (symbol is IArrayTypeSymbol array)
            {
                pending.Enqueue((array.ElementType, depth + 1));
                continue;
            }

            if (symbol is not INamedTypeSymbol type)
            {
                continue;
            }

            if (type.AllInterfaces.Any(i => AuthoringSymbols.Is(i, union)))
            {
                yield return type;
                continue;
            }

            if (type.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T ||
                AuthoringSymbols.Is(type.OriginalDefinition, memory) || AuthoringSymbols.Is(type.OriginalDefinition, readOnlyMemory))
            {
                pending.Enqueue((type.TypeArguments[0], depth + 1));
                continue;
            }

            if (type.SpecialType != SpecialType.None && type.OriginalDefinition.SpecialType != SpecialType.System_Collections_Generic_IEnumerable_T)
            {
                continue;
            }

            foreach (var attribute in type.GetAttributes())
            {
                if (AuthoringSymbols.Is(attribute.AttributeClass, derived) &&
                    attribute.ConstructorArguments.FirstOrDefault().Value is ITypeSymbol subtype)
                {
                    pending.Enqueue((subtype, depth + 1));
                }
            }

            var collection = false;
            foreach (var candidate in type.AllInterfaces.Prepend(type))
            {
                if (candidate.OriginalDefinition.SpecialType == SpecialType.System_Collections_Generic_IEnumerable_T ||
                    AuthoringSymbols.Is(candidate.OriginalDefinition, asyncEnumerable))
                {
                    collection = true;
                    pending.Enqueue((candidate.TypeArguments[0], depth + 1));
                }
            }

            if (collection)
            {
                continue;
            }

            if (type.BaseType is { } parent)
            {
                pending.Enqueue((parent, depth + 1));
            }

            if (type.TypeKind == TypeKind.Interface)
            {
                foreach (var inherited in type.Interfaces)
                {
                    pending.Enqueue((inherited, depth + 1));
                }
            }

            foreach (var member in type.GetMembers())
            {
                if (!member.IsStatic && (member is IPropertySymbol or IFieldSymbol) && SerializedType(member) is { } child)
                {
                    pending.Enqueue((child, depth + 1));
                }
            }
        }
    }

    private ITypeSymbol? SerializedType(ISymbol member)
    {
        var attributes = member.GetAttributes();
        var ignored = attributes.FirstOrDefault(a => AuthoringSymbols.Is(a.AttributeClass, ignore));
        if (ignored is not null && !ignored.NamedArguments.Any(pair => pair.Key == nameof(JsonIgnoreAttribute.Condition) &&
            pair.Value.Value is int condition && condition != (int)JsonIgnoreCondition.Always))
        {
            return null;
        }

        var included = attributes.Any(a => AuthoringSymbols.Is(a.AttributeClass, include));
        return member switch
        {
            IFieldSymbol field when included => field.Type,
            IPropertySymbol { IsIndexer: false } property when included ||
                property.GetMethod?.DeclaredAccessibility == Accessibility.Public ||
                property.SetMethod?.DeclaredAccessibility == Accessibility.Public => property.Type,
            _ => null,
        };
    }
}
