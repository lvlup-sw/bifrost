// =============================================================================
// <copyright file="CleanBreakRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI032 (U-23): enforces clean-break, single-version cutovers without compatibility shims:
/// (1) bans <see cref="ObsoleteAttribute"/> declarations across every enrolled ring;
/// (2) bans <c>Legacy</c>, <c>Backcompat</c>, and <c>Deprecated</c> type and member declarations in
/// Ring 1 product projects outside declared schema-migration drain owners;
/// (3) bans coexisting <c>*V1</c> and <c>*V2</c> sibling types sharing a stem in the same namespace
/// in Ring 1 product projects; and
/// (4) bans <c>internal</c> or <c>private</c> methods in Ring 1 product projects whose body solely
/// forwards all parameters unchanged to a same-named overload while discarding an <c>out _</c> parameter.
/// </summary>
internal static class CleanBreakRule
{
    private const string ObsoleteAttributeFullName = "System.ObsoleteAttribute";
    private const string ProductProjectsList = "productProjects";

    /// <summary>Gets the string list names read from the rule scope.</summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray.Create(ProductProjectsList);

    /// <summary>Gets the setting names read from the rule scope (none for BFI032).</summary>
    public static ImmutableArray<string> SettingNames => ImmutableArray<string>.Empty;

    /// <summary>Registers BFI032 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        RuleReporter reporter,
        List<string> problems)
    {
        _ = problems;
        var owners = new HashSet<string>(scope.Owners, StringComparer.Ordinal);
        var productProjects = scope.List(ProductProjectsList);
        string assemblyName = start.Compilation.AssemblyName ?? string.Empty;
        bool isProduct = productProjects.IsEmpty || productProjects.Contains(assemblyName, StringComparer.Ordinal);
        var checks = new Checks(owners, isProduct, scope.EntryPoint, reporter);

        start.RegisterSymbolAction(
            checks.CheckSymbol,
            SymbolKind.NamedType,
            SymbolKind.Method,
            SymbolKind.Property,
            SymbolKind.Field,
            SymbolKind.Event);

        if (!isProduct)
        {
            return;
        }

        start.RegisterOperationBlockAction(checks.CheckOperationBlock);
        start.RegisterCompilationEndAction(checks.ReportCoexistingVersionedTypes);
    }

    private static bool ShouldSkipSymbol(ISymbol symbol)
    {
        if (symbol.IsImplicitlyDeclared)
        {
            return true;
        }

        return symbol is IMethodSymbol method
            && (method.AssociatedSymbol is not null
                || method.MethodKind is MethodKind.Constructor or MethodKind.StaticConstructor or MethodKind.Destructor);
    }

    private static bool TryFindForbiddenCompatToken(string name, out string token)
    {
        if (name.IndexOf("Legacy", StringComparison.OrdinalIgnoreCase) >= 0)
        {
            token = "Legacy";
            return true;
        }

        if (name.IndexOf("Backcompat", StringComparison.OrdinalIgnoreCase) >= 0)
        {
            token = "Backcompat";
            return true;
        }

        if (name.IndexOf("Deprecated", StringComparison.OrdinalIgnoreCase) >= 0)
        {
            token = "Deprecated";
            return true;
        }

        token = string.Empty;
        return false;
    }

    private static bool TryParseVersionedStem(string name, out string stem, out int version)
    {
        stem = string.Empty;
        version = 0;
        int end = name.Length - 1;
        while (end >= 0 && char.IsDigit(name[end]))
        {
            end--;
        }

        if (end <= 0 || end == name.Length - 1 || name[end] != 'V' || !char.IsLetterOrDigit(name[end - 1]))
        {
            return false;
        }

        if (!int.TryParse(name.Substring(end + 1), out version) || version <= 0)
        {
            return false;
        }

        stem = name.Substring(0, end);
        return true;
    }

    private static string ContainerKey(INamedTypeSymbol type) =>
        type.ContainingType is not null
            ? TypeNames.FullName(type.ContainingType)
            : (type.ContainingNamespace?.IsGlobalNamespace == false ? type.ContainingNamespace.ToDisplayString() : string.Empty);

    private static IInvocationOperation? ExtractSingleBodyInvocation(ImmutableArray<IOperation> blocks)
    {
        if (blocks.Length != 1 || blocks[0] is not IBlockOperation block || block.Operations.Length != 1)
        {
            return null;
        }

        return block.Operations[0] switch
        {
            IReturnOperation { ReturnedValue: { } returned } => RoslynUnwrap.ImplicitBuiltInConversions(returned) as IInvocationOperation,
            IExpressionStatementOperation { Operation: { } expr } => RoslynUnwrap.ImplicitBuiltInConversions(expr) as IInvocationOperation,
            _ => null,
        };
    }

    private static bool IsOutDiscardingSameOverloadShim(IMethodSymbol method, IInvocationOperation call)
    {
        var target = call.TargetMethod;
        if (target.Name != method.Name
            || SymbolEqualityComparer.Default.Equals(target.OriginalDefinition, method.OriginalDefinition)
            || !SymbolEqualityComparer.Default.Equals(target.ContainingType, method.ContainingType)
            || call.Arguments.Length != method.Parameters.Length + 1)
        {
            return false;
        }

        if (!ForwardsAllLeadingParameters(method.Parameters, call.Arguments))
        {
            return false;
        }

        var trailing = call.Arguments[method.Parameters.Length];
        return trailing.Parameter is { RefKind: RefKind.Out }
            && RoslynUnwrap.ImplicitBuiltInConversions(trailing.Value) is IDiscardOperation;
    }

    private static bool ForwardsAllLeadingParameters(
        ImmutableArray<IParameterSymbol> parameters,
        ImmutableArray<IArgumentOperation> arguments)
    {
        for (int i = 0; i < parameters.Length; i++)
        {
            var argValue = RoslynUnwrap.ImplicitBuiltInConversions(arguments[i].Value);
            if (argValue is not IParameterReferenceOperation paramRef
                || !SymbolEqualityComparer.Default.Equals(paramRef.Parameter, parameters[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static string Place(ISymbol symbol) =>
        symbol is INamedTypeSymbol named
            ? TypeNames.FullName(named)
            : (symbol.ContainingType is null ? symbol.Name : TypeNames.FullName(symbol.ContainingType) + "." + symbol.Name);

    private sealed class Checks(
        HashSet<string> owners,
        bool isProduct,
        string entryPoint,
        RuleReporter reporter)
    {
        private readonly HashSet<string> owners = owners;
        private readonly bool isProduct = isProduct;
        private readonly string entryPoint = entryPoint;
        private readonly RuleReporter reporter = reporter;
        private readonly ConcurrentBag<VersionedTypeEntry> versionedTypes = new();

        public void CheckSymbol(SymbolAnalysisContext context)
        {
            var symbol = context.Symbol;
            if (ShouldSkipSymbol(symbol))
            {
                return;
            }

            if (TypeNames.Attribute(symbol, ObsoleteAttributeFullName) is not null)
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.CleanBreak,
                    RoslynSymbols.SourceLocationOrNone(symbol),
                    "[Obsolete] on " + symbol.Name,
                    Place(symbol),
                    this.entryPoint);
            }

            if (!this.isProduct || TypeNames.EnclosingIn(symbol, this.owners) is not null)
            {
                return;
            }

            if (TryFindForbiddenCompatToken(symbol.Name, out var token))
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.CleanBreak,
                    RoslynSymbols.SourceLocationOrNone(symbol),
                    token + " declaration '" + symbol.Name + "'",
                    Place(symbol),
                    this.entryPoint);
            }

            if (symbol is INamedTypeSymbol type && TryParseVersionedStem(type.Name, out var stem, out var version))
            {
                this.versionedTypes.Add(new VersionedTypeEntry(ContainerKey(type), stem, version, type));
            }
        }

        public void CheckOperationBlock(OperationBlockAnalysisContext context)
        {
            if (context.OwningSymbol is not IMethodSymbol method
                || method.IsImplicitlyDeclared
                || method.MethodKind != MethodKind.Ordinary
                || method.DeclaredAccessibility is not (Accessibility.Private or Accessibility.Internal or Accessibility.ProtectedAndInternal)
                || TypeNames.EnclosingIn(method, this.owners) is not null)
            {
                return;
            }

            var call = ExtractSingleBodyInvocation(context.OperationBlocks);
            if (call is null || !IsOutDiscardingSameOverloadShim(method, call))
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.CleanBreak,
                RoslynSymbols.SourceLocationOrNone(method),
                "out-discarding forwarding shim '" + method.Name + "'",
                Place(method),
                this.entryPoint);
        }

        public void ReportCoexistingVersionedTypes(CompilationAnalysisContext context)
        {
            var groups = this.versionedTypes
                .GroupBy(static entry => entry.Container + "::" + entry.Stem, StringComparer.Ordinal)
                .ToList();
            foreach (var group in groups)
            {
                this.ReportGroupIfMultiVersion(context, group);
            }
        }

        private void ReportGroupIfMultiVersion(
            CompilationAnalysisContext context,
            IGrouping<string, VersionedTypeEntry> group)
        {
            var distinctVersions = group
                .Select(static entry => entry.Version)
                .Distinct()
                .OrderBy(static v => v)
                .ToList();
            if (distinctVersions.Count < 2)
            {
                return;
            }

            string label = string.Join("/", distinctVersions.Select(static v => "V" + v.ToString(System.Globalization.CultureInfo.InvariantCulture)));
            foreach (var entry in group.OrderBy(static e => e.Type.Name, StringComparer.Ordinal))
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.CleanBreak,
                    RoslynSymbols.SourceLocationOrNone(entry.Type),
                    "coexisting " + label + " sibling type '" + entry.Type.Name + "'",
                    Place(entry.Type),
                    this.entryPoint);
            }
        }
    }

    private sealed class VersionedTypeEntry(string container, string stem, int version, INamedTypeSymbol type)
    {
        public string Container { get; } = container;

        public string Stem { get; } = stem;

        public int Version { get; } = version;

        public INamedTypeSymbol Type { get; } = type;
    }
}
