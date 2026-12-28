// =============================================================================
// <copyright file="UniversalLifecycleAndRetryCeremonyRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.CodeAnalysis;

namespace Bifrost.Analyzers.Rules;

/// <summary>Identifies the owners of paired setup and teardown.</summary>
internal static class UniversalLifecycleAndRetryCeremonyRule
{
    private const string Primitive = "Bifrost.Conventions.ResourcePrimitiveAttribute";
    private const string GeneratorPrimitive = "Bifrost.Generators.Conventions.ResourcePrimitiveAttribute";

    /// <summary>Checks the marker, including its source-linked namespace in the schema and generator.</summary>
    /// <param name="owner">The containing type.</param>
    /// <returns>Whether the type owns paired setup and teardown.</returns>
    internal static bool IsPrimitive(INamedTypeSymbol? owner) =>
        owner is not null && (TypeNames.Attribute(owner, Primitive) is not null
            || TypeNames.Attribute(owner, GeneratorPrimitive) is not null
            || TypeNames.Attribute(owner, "Bifrost.Contracts.Conventions.ResourcePrimitiveAttribute") is not null
            || TypeNames.Attribute(owner, "Bifrost.Schema.Conventions.ResourcePrimitiveAttribute") is not null);
}
