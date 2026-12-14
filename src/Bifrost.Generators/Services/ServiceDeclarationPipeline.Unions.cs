// =============================================================================
// <copyright file="ServiceDeclarationPipeline.Unions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Serialization;

using Bifrost.Generators.ServiceModel;

namespace Bifrost.Generators.Services;

internal static partial class ServiceDeclarationPipeline
{
    /// <summary>Prevent the default serializer from writing an untagged native union into a job or checkpoint.</summary>
    /// <remarks>
    /// Visit each declaration once and inspect concrete arguments separately. Expanding constructed
    /// members of Node&lt;T&gt;.Next of type Node&lt;List&lt;T&gt;&gt; would create infinitely many symbols.
    /// </remarks>
    private static bool ValidateUnionContracts(
        Compilation compilation,
        Dictionary<(string Kind, VersionedKey Key), ImmutableArray<ITypeSymbol>> types,
        List<Diagnostic> diagnostics,
        Location location)
    {
        var union = compilation.GetTypeByMetadataName("System.Runtime.CompilerServices.IUnion");
        if (union is null)
        {
            return true;
        }

        var converter = compilation.GetTypeByMetadataName("System.Text.Json.Serialization.JsonConverterAttribute");
        var contract = compilation.GetTypeByMetadataName("Bifrost.Contracts.WorkflowUnionConverter`1");
        var ignore = compilation.GetTypeByMetadataName("System.Text.Json.Serialization.JsonIgnoreAttribute");
        var include = compilation.GetTypeByMetadataName("System.Text.Json.Serialization.JsonIncludeAttribute");
        var expanded = new HashSet<ITypeSymbol>(SymbolEqualityComparer.Default);
        var visited = new HashSet<ITypeSymbol>(SymbolEqualityComparer.Default);
        var pending = new Stack<ITypeSymbol>(types.Values.SelectMany(items => items));
        var valid = true;
        while (pending.Count != 0)
        {
            var symbol = pending.Pop();
            if (symbol is IArrayTypeSymbol array)
            {
                pending.Push(array.ElementType);
                continue;
            }

            if (symbol is not INamedTypeSymbol type || !visited.Add(type))
            {
                continue;
            }

            if (type.AllInterfaces.Any(i => AuthoringSymbols.Is(i, union)))
            {
                if (!type.GetAttributes().Any(a => AuthoringSymbols.Is(a.AttributeClass, converter) &&
                    a.ConstructorArguments.Length == 1 && a.ConstructorArguments[0].Value is INamedTypeSymbol codec &&
                    IsUnionConverter(codec, type, contract)))
                {
                    Report(diagnostics, type.Locations.FirstOrDefault(l => l.IsInSource) ?? location,
                        new("BF119", "union", $"Declare [JsonConverter(typeof(...))] on '{type.Name}' with versioned case tags and schemas. " +
                            $"Derive the converter from WorkflowUnionConverter<{type.Name}> and supply a public parameterless constructor."));
                    valid = false;
                }

                continue;
            }

            foreach (var argument in type.TypeArguments)
            {
                pending.Push(argument);
            }

            var definition = type.OriginalDefinition;
            if (definition.SpecialType != SpecialType.None || definition.TypeKind is not (TypeKind.Class or TypeKind.Struct or TypeKind.Interface) ||
                !expanded.Add(definition))
            {
                continue;
            }

            if (definition.BaseType is { } parent)
            {
                pending.Push(parent);
            }

            if (definition.TypeKind == TypeKind.Interface)
            {
                foreach (var inherited in definition.Interfaces)
                {
                    pending.Push(inherited);
                }
            }

            foreach (var property in definition.GetMembers().OfType<IPropertySymbol>())
            {
                if (property.IsStatic || property.IsIndexer || property.GetMethod is null)
                {
                    continue;
                }

                var attributes = property.GetAttributes();
                if (property.GetMethod.DeclaredAccessibility != Accessibility.Public &&
                    !attributes.Any(a => AuthoringSymbols.Is(a.AttributeClass, include)))
                {
                    continue;
                }

                var ignored = attributes.FirstOrDefault(a => AuthoringSymbols.Is(a.AttributeClass, ignore));
                if (ignored is null || ignored.NamedArguments.Any(pair => pair.Key == nameof(JsonIgnoreAttribute.Condition) &&
                    pair.Value.Value is int condition && condition != (int)JsonIgnoreCondition.Always))
                {
                    pending.Push(property.Type);
                }
            }
        }

        return valid;
    }

    private static bool IsUnionConverter(INamedTypeSymbol codec, INamedTypeSymbol union, INamedTypeSymbol? contract)
    {
        if (codec.IsAbstract || codec.IsUnboundGenericType ||
            !codec.InstanceConstructors.Any(c => c.DeclaredAccessibility == Accessibility.Public && c.Parameters.Length == 0))
        {
            return false;
        }

        for (var current = codec.BaseType; current is not null; current = current.BaseType)
        {
            if (AuthoringSymbols.Is(current.OriginalDefinition, contract))
            {
                return AuthoringSymbols.Is(current.TypeArguments[0], union);
            }
        }

        return false;
    }
}
