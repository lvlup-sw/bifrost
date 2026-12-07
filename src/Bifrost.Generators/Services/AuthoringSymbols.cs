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
    internal static INamedTypeSymbol? GetAuthoringType(Compilation compilation, string metadataName) =>
        compilation.SourceModule.ReferencedAssemblySymbols
            .Where(assembly => StringComparer.Ordinal.Equals(assembly.Identity.Name, "Strategos"))
            .Select(assembly => assembly.GetTypeByMetadataName(metadataName))
            .FirstOrDefault(symbol => symbol is not null);

    internal static bool Is(ISymbol? actual, ISymbol? expected) =>
        actual is not null && expected is not null && SymbolEqualityComparer.Default.Equals(actual, expected);
}
