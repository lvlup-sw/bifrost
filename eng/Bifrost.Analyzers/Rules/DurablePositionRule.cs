// =============================================================================
// <copyright file="DurablePositionRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI007 (U-12): a declared durable position lacks its evidence, discovery or recovery
/// binding. A catalog is an enum that carries <c>[DurablePositionCatalog(typeof(Bindings))]</c>
/// or that the scope file names; every member needs <c>[DurablePosition]</c> with an
/// evidence type and discovery and recovery names of methods on the binding type. A
/// position declared outside a catalog has no discovery and is rejected too.
/// </summary>
internal static class DurablePositionRule
{
    /// <summary>The metadata name of the catalog marker.</summary>
    public const string CatalogAttribute = "Bifrost.Conventions.DurablePositionCatalogAttribute";

    /// <summary>The metadata name of the position marker.</summary>
    public const string PositionAttribute = "Bifrost.Conventions.DurablePositionAttribute";

    /// <summary>Registers the rule for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(CompilationStartAnalysisContext start, RuleScope scope, RuleReporter reporter, List<string> problems)
    {
        var catalogs = new HashSet<string>(scope.Catalogs, StringComparer.Ordinal);
        foreach (var name in scope.Catalogs)
        {
            if (start.Compilation.GetTypesByMetadataName(name).IsEmpty && !BelongsToUnreferencedScopedProject(start.Compilation, scope, name))
            {
                problems.Add("rule '" + scope.Id + "' names catalog '" + name + "', which does not resolve in this project");
            }
        }

        start.RegisterSymbolAction(context => CheckType(context, catalogs, scope.EntryPoint, reporter), SymbolKind.NamedType);
    }

    private static bool BelongsToUnreferencedScopedProject(Compilation compilation, RuleScope scope, string metadataName) =>
        scope.Projects.Any(project =>
            !string.Equals(project, compilation.AssemblyName, StringComparison.Ordinal)
            && !compilation.ReferencedAssemblyNames.Any(reference => string.Equals(reference.Name, project, StringComparison.Ordinal))
            && metadataName.StartsWith(project + ".", StringComparison.Ordinal));

    private static void CheckType(SymbolAnalysisContext context, HashSet<string> catalogs, string entryPoint, RuleReporter reporter)
    {
        var type = (INamedTypeSymbol)context.Symbol;
        if (type.TypeKind != TypeKind.Enum)
        {
            return;
        }

        var catalog = TypeNames.Attribute(type, CatalogAttribute);
        var fields = type.GetMembers().OfType<IFieldSymbol>().Where(field => field.HasConstantValue).ToList();
        if (catalog is null)
        {
            if (catalogs.Contains(TypeNames.FullName(type)))
            {
                Report(context, reporter, type, type.Name, "its [DurablePositionCatalog] declaration with a binding type", entryPoint);
            }

            foreach (var field in fields.Where(field => TypeNames.Attribute(field, PositionAttribute) is not null))
            {
                Report(context, reporter, field, Name(field), "a [DurablePositionCatalog] on its enum, so nothing discovers it", entryPoint);
            }

            return;
        }

        var bindings = catalog.ConstructorArguments.Length == 1 ? catalog.ConstructorArguments[0].Value as INamedTypeSymbol : null;
        if (bindings is null)
        {
            Report(context, reporter, type, type.Name, "a binding type in its [DurablePositionCatalog]", entryPoint);
            return;
        }

        foreach (var field in fields)
        {
            CheckPosition(context, reporter, field, bindings, entryPoint);
        }
    }

    private static void CheckPosition(SymbolAnalysisContext context, RuleReporter reporter, IFieldSymbol field, INamedTypeSymbol bindings, string entryPoint)
    {
        var position = TypeNames.Attribute(field, PositionAttribute);
        if (position is null)
        {
            Report(context, reporter, field, Name(field), "a [DurablePosition] declaration", entryPoint);
            return;
        }

        var arguments = position.NamedArguments.ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.Ordinal);
        if (!arguments.TryGetValue("Evidence", out var evidence) || evidence.Value is not ITypeSymbol)
        {
            Report(context, reporter, field, Name(field), "an evidence binding", entryPoint);
        }

        foreach (var binding in new[] { "Discovery", "Recovery" })
        {
            var name = arguments.TryGetValue(binding, out var value) ? value.Value as string : null;
            if (string.IsNullOrWhiteSpace(name))
            {
                Report(context, reporter, field, Name(field), "a " + binding.ToLowerInvariant() + " binding", entryPoint);
            }
            else if (!bindings.GetMembers(name!).OfType<IMethodSymbol>().Any())
            {
                Report(
                    context,
                    reporter,
                    field,
                    Name(field),
                    "a " + binding.ToLowerInvariant() + " binding: '" + bindings.Name + "' has no method '" + name + "'",
                    entryPoint);
            }
        }
    }

    private static string Name(IFieldSymbol field) => field.ContainingType.Name + "." + field.Name;

    private static void Report(SymbolAnalysisContext context, RuleReporter reporter, ISymbol symbol, string name, string missing, string entryPoint) =>
        reporter.Report(context.ReportDiagnostic, BfiCatalog.DurablePosition, symbol.Locations.FirstOrDefault() ?? Location.None, name, missing, entryPoint);
}
