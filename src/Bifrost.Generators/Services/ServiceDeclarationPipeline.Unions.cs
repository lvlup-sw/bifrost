// =============================================================================
// <copyright file="ServiceDeclarationPipeline.Unions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Shared;
using Bifrost.Generators.ServiceModel;

namespace Bifrost.Generators.Services;

internal static partial class ServiceDeclarationPipeline
{
    /// <summary>Prevent the default serializer from writing an untagged native union into a job or checkpoint.</summary>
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
        var valid = true;
        var walker = new SerializedContractWalker(compilation);
        foreach (var type in walker.Walk(types.Values.SelectMany(items => items), union))
        {
            if (HasValidUnionConverterAttribute(type, converter, contract))
            {
                continue;
            }

            var typeLocation = RoslynSymbols.SourceLocationOrNone(type);
            Report(diagnostics, typeLocation != Location.None ? typeLocation : location,
                new("BF119", "union", $"Declare [JsonConverter(typeof(...))] on '{type.Name}' with versioned case tags and schemas. " +
                    $"Derive the converter from WorkflowUnionConverter<{type.Name}> and supply a public parameterless constructor."));
            valid = false;
        }

        if (walker.Unsupported is { } shape)
        {
            var shapeLocation = RoslynSymbols.SourceLocationOrNone(shape);
            Report(diagnostics, shapeLocation != Location.None ? shapeLocation : location,
                new("BF119", "union", $"Cannot prove the serialized contract of '{shape.Name}'. Use a bounded, concrete payload shape."));
            return false;
        }

        return valid;
    }

    private static bool HasValidUnionConverterAttribute(
        INamedTypeSymbol type,
        INamedTypeSymbol? converter,
        INamedTypeSymbol? contract) =>
        type.GetAttributes().Any(a =>
            AuthoringSymbols.Is(a.AttributeClass, converter) &&
            a.ConstructorArguments.Length == 1 &&
            RoslynSymbols.TryGetConstructorArg(a, 0, out var arg) &&
            arg.Value is INamedTypeSymbol codec &&
            IsUnionConverter(codec, type, contract));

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
