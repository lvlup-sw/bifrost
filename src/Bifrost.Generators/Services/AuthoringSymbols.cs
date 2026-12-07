// =============================================================================
// <copyright file="AuthoringSymbols.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.CodeAnalysis;

namespace Strategos.Generators.Services;

/// <summary>Identifies descriptor types from the workflow authoring assembly.</summary>
internal static class AuthoringSymbols
{
    internal static IAssemblySymbol? FindAuthoringAssembly(Compilation compilation)
    {
        foreach (var assembly in compilation.SourceModule.ReferencedAssemblySymbols)
        {
            if (StringComparer.Ordinal.Equals(assembly.Identity.Name, "Strategos"))
            {
                return assembly;
            }
        }

        return null;
    }

    internal static INamedTypeSymbol? GetAuthoringType(Compilation compilation, string metadataName)
    {
        foreach (var assembly in compilation.SourceModule.ReferencedAssemblySymbols)
        {
            if (StringComparer.Ordinal.Equals(assembly.Identity.Name, "Strategos")
                && assembly.GetTypeByMetadataName(metadataName) is { } symbol)
            {
                return symbol;
            }
        }

        return null;
    }

    internal static bool Is(ISymbol? actual, ISymbol? expected) =>
        actual is not null && expected is not null && SymbolEqualityComparer.Default.Equals(actual, expected);
}
