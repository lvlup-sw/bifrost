// =============================================================================
// <copyright file="FluentMigrationInventory.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Strategos.Tests.PublicApi;

internal static class FluentMigrationInventory
{
    internal static IEnumerable<string> Signatures(IEnumerable<Type> owners, Func<INamedTypeSymbol, ISymbol, bool>? include = null)
    {
        var types = owners.ToArray();
        var assembly = types.First().Assembly;
        var reference = MetadataReference.CreateFromFile(assembly.Location);
        var platform = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator);
        var references = platform.Where(p => !string.Equals(p, assembly.Location, StringComparison.Ordinal))
            .Select(p => MetadataReference.CreateFromFile(p));
        var compilation = CSharpCompilation.Create("StepMigrationInventory", references: references.Append(reference));
        var symbols = (IAssemblySymbol)compilation.GetAssemblyOrModuleSymbol(reference)!;
        return types.SelectMany(t => Members(symbols.GetTypeByMetadataName(t.FullName!)!, include)).Order(StringComparer.Ordinal);
    }

    private static IEnumerable<string> Members(INamedTypeSymbol owner, Func<INamedTypeSymbol, ISymbol, bool>? include)
    {
        var format = SymbolDisplayFormat.CSharpErrorMessageFormat
            .WithGenericsOptions(SymbolDisplayGenericsOptions.IncludeTypeParameters | SymbolDisplayGenericsOptions.IncludeTypeConstraints)
            .WithMemberOptions(SymbolDisplayMemberOptions.IncludeContainingType | SymbolDisplayMemberOptions.IncludeType | SymbolDisplayMemberOptions.IncludeParameters)
            .WithParameterOptions(SymbolDisplayParameterOptions.IncludeParamsRefOut | SymbolDisplayParameterOptions.IncludeType | SymbolDisplayParameterOptions.IncludeName | SymbolDisplayParameterOptions.IncludeDefaultValue)
            .WithMiscellaneousOptions(SymbolDisplayMiscellaneousOptions.UseSpecialTypes | SymbolDisplayMiscellaneousOptions.IncludeNullableReferenceTypeModifier);
        foreach (var member in owner.GetMembers().Where(m => m.DeclaredAccessibility == Accessibility.Public))
        {
            if ((member is IPropertySymbol || member is IMethodSymbol { MethodKind: MethodKind.Ordinary or MethodKind.Constructor })
                && (include is null || include(owner, member)))
            {
                yield return member.ToDisplayString(format);
            }
        }
    }
}
