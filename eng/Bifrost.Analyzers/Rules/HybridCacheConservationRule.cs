// =============================================================================
// <copyright file="HybridCacheConservationRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI036 (U-22): enforces zero-clone L1 representation conservation and read-only L2 probe L1 promotion
/// across <c>HybridCache</c> consumers in Ring 1:
/// (1) every closed concrete reference type cached via <c>HybridCache.GetOrCreateAsync</c> or <c>HybridCache.SetAsync</c>
/// (other than <c>string</c>) must be <c>sealed</c> and carry <c>[ImmutableObject(true)]</c> so FusionCache shares L1
/// instances without per-hit defensive binary serialization clones; and
/// (2) combining <c>HybridCacheEntryFlags.DisableUnderlyingData</c> with <c>HybridCacheEntryFlags.DisableLocalCacheWrite</c>
/// is forbidden outside declared <c>dualL1Owners</c> that maintain their own primary bounded L1 cache.
/// </summary>
internal static class HybridCacheConservationRule
{
    /// <summary>The list of Ring 1 types that maintain a dedicated primary L1 cache in front of <c>HybridCache</c>.</summary>
    internal const string DualL1Owners = "dualL1Owners";

    private const string HybridCacheMetadataName = "Microsoft.Extensions.Caching.Hybrid.HybridCache";
    private const string HybridCacheEntryFlagsMetadataName = "Microsoft.Extensions.Caching.Hybrid.HybridCacheEntryFlags";
    private const string ImmutableObjectAttributeFullName = "System.ComponentModel.ImmutableObjectAttribute";

    private const string ImmutableTypeDropIn =
        "a sealed [ImmutableObject(true)] class or record (such as ImmutableCacheBytes)";

    private const string ProbeFlagsDropIn =
        "L1-populating read-only L2 probe options without DisableLocalCacheWrite, or a declared dualL1Owners type";

    /// <summary>Gets the string list names read from the rule scope.</summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray.Create(DualL1Owners);

    /// <summary>Gets the setting names read from the rule scope.</summary>
    public static ImmutableArray<string> SettingNames => ImmutableArray<string>.Empty;

    /// <summary>Registers BFI036 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        BfiSymbolCache symbols,
        RuleReporter reporter,
        List<string> problems)
    {
        if (!scope.Symbols.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' does not read 'symbols'; it must be empty");
        }

        if (!scope.Restrictions.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' does not read 'restrictions'; it must be empty");
        }

        var hybridCaches = symbols.GetTypesByMetadataName(HybridCacheMetadataName);
        var entryFlags = symbols.GetTypesByMetadataName(HybridCacheEntryFlagsMetadataName);
        if (hybridCaches.IsEmpty && entryFlags.IsEmpty)
        {
            return;
        }

        var owners = new HashSet<string>(scope.Owners, StringComparer.Ordinal);
        var dualL1Owners = new HashSet<string>(scope.List(DualL1Owners), StringComparer.Ordinal);
        long forbiddenFlagsMask = ResolveForbiddenFlagsMask(entryFlags);
        var checks = new Checks(hybridCaches, entryFlags, forbiddenFlagsMask, owners, dualL1Owners, reporter);

        if (!hybridCaches.IsEmpty)
        {
            start.RegisterOperationAction(checks.CheckInvocation, OperationKind.Invocation);
            start.RegisterOperationAction(checks.CheckMethodReference, OperationKind.MethodReference);
        }

        if (!entryFlags.IsEmpty && forbiddenFlagsMask != 0)
        {
            start.RegisterOperationAction(checks.CheckBinaryOperation, OperationKind.Binary);
        }
    }

    private static long ResolveForbiddenFlagsMask(ImmutableArray<INamedTypeSymbol> entryFlagsTypes)
    {
        for (int i = 0; i < entryFlagsTypes.Length; i++)
        {
            if (TryReadForbiddenMask(entryFlagsTypes[i], out long mask))
            {
                return mask;
            }
        }

        return 0;
    }

    private static bool TryReadForbiddenMask(INamedTypeSymbol flagsType, out long mask)
    {
        long underlying = 0;
        long localWrite = 0;
        bool hasUnderlying = false;
        bool hasLocalWrite = false;
        foreach (var member in flagsType.GetMembers())
        {
            if (member is IFieldSymbol { HasConstantValue: true } field && field.Name == "DisableUnderlyingData")
            {
                hasUnderlying = TryConvertToInt64(field.ConstantValue, out underlying);
            }
            else if (member is IFieldSymbol { HasConstantValue: true } writeField && writeField.Name == "DisableLocalCacheWrite")
            {
                hasLocalWrite = TryConvertToInt64(writeField.ConstantValue, out localWrite);
            }
        }

        mask = hasUnderlying && hasLocalWrite ? underlying | localWrite : 0;
        return mask != 0;
    }

    private static bool IsPermittedCachedValueType(ITypeSymbol? type)
    {
        if (type is null
            || type.IsValueType
            || type.TypeKind is TypeKind.TypeParameter or TypeKind.Error
            || type.SpecialType == SpecialType.System_String)
        {
            return true;
        }

        return type is INamedTypeSymbol { TypeKind: TypeKind.Class, IsSealed: true } named
            && HasImmutableObjectTrue(named);
    }

    private static bool HasImmutableObjectTrue(INamedTypeSymbol type) =>
        RoslynSymbols.TryGetAttribute(type, ImmutableObjectAttributeFullName, out var attribute)
        && RoslynSymbols.ConstructorValue(attribute, 0) is true;

    private static bool MatchesAny(ImmutableArray<INamedTypeSymbol> known, ITypeSymbol? candidate)
    {
        if (candidate is not INamedTypeSymbol named)
        {
            return false;
        }

        for (int i = 0; i < known.Length; i++)
        {
            if (SymbolEqualityComparer.Default.Equals(known[i], named.OriginalDefinition))
            {
                return true;
            }
        }

        return false;
    }

    private static bool DerivesFromAny(ImmutableArray<INamedTypeSymbol> known, ITypeSymbol? candidate)
    {
        for (var current = candidate; current is not null; current = current.BaseType)
        {
            if (MatchesAny(known, current))
            {
                return true;
            }
        }

        return false;
    }

    private static bool TryConvertToInt64(object? value, out long result)
    {
        switch (value)
        {
            case byte v:
                result = v;
                return true;
            case sbyte v:
                result = v;
                return true;
            case short v:
                result = v;
                return true;
            case ushort v:
                result = v;
                return true;
            case int v:
                result = v;
                return true;
            case uint v:
                result = v;
                return true;
            case long v:
                result = v;
                return true;
            default:
                result = 0;
                return false;
        }
    }

    private static string Place(ISymbol? symbol) =>
        symbol switch
        {
            null => "<global>",
            INamedTypeSymbol named => TypeNames.FullName(named),
            _ when symbol.ContainingType is not null => TypeNames.FullName(symbol.ContainingType) + "." + symbol.Name,
            _ => symbol.Name,
        };

    private sealed class Checks(
        ImmutableArray<INamedTypeSymbol> hybridCaches,
        ImmutableArray<INamedTypeSymbol> entryFlags,
        long forbiddenFlagsMask,
        HashSet<string> owners,
        HashSet<string> dualL1Owners,
        RuleReporter reporter)
    {
        private readonly ImmutableArray<INamedTypeSymbol> hybridCaches = hybridCaches;
        private readonly ImmutableArray<INamedTypeSymbol> entryFlags = entryFlags;
        private readonly long forbiddenFlagsMask = forbiddenFlagsMask;
        private readonly HashSet<string> owners = owners;
        private readonly HashSet<string> dualL1Owners = dualL1Owners;
        private readonly RuleReporter reporter = reporter;

        public void CheckInvocation(OperationAnalysisContext context)
        {
            var invocation = (IInvocationOperation)context.Operation;
            this.CheckMethod(context, invocation.TargetMethod, invocation.Syntax.GetLocation());
        }

        public void CheckMethodReference(OperationAnalysisContext context)
        {
            var methodRef = (IMethodReferenceOperation)context.Operation;
            this.CheckMethod(context, methodRef.Method, methodRef.Syntax.GetLocation());
        }

        private void CheckMethod(OperationAnalysisContext context, IMethodSymbol method, Location location)
        {
            if (method.Name is not ("GetOrCreateAsync" or "SetAsync")
                || method.TypeArguments.IsEmpty
                || !DerivesFromAny(this.hybridCaches, method.ContainingType)
                || TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
            {
                return;
            }

            var rawType = method.TypeArguments[method.TypeArguments.Length - 1];
            var cachedType = RoslynSymbols.UnwrapNullable(rawType);
            if (IsPermittedCachedValueType(cachedType))
            {
                return;
            }

            string display = cachedType?.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat) ?? rawType.Name;
            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.HybridCacheConservation,
                location,
                "HybridCache." + method.Name + "<" + display + ">",
                Place(context.ContainingSymbol),
                ImmutableTypeDropIn);
        }

        public void CheckBinaryOperation(OperationAnalysisContext context)
        {
            var binary = (IBinaryOperation)context.Operation;
            if (binary.OperatorKind != BinaryOperatorKind.Or
                || !MatchesAny(this.entryFlags, binary.Type)
                || IsNestedFlagsBinary(binary, this.entryFlags))
            {
                return;
            }

            if (!binary.ConstantValue.HasValue
                || !TryConvertToInt64(binary.ConstantValue.Value, out long flags)
                || (flags & this.forbiddenFlagsMask) != this.forbiddenFlagsMask)
            {
                return;
            }

            if (TypeNames.EnclosingIn(context.ContainingSymbol, this.dualL1Owners) is not null
                || TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.HybridCacheConservation,
                binary.Syntax.GetLocation(),
                "HybridCacheEntryFlags.DisableUnderlyingData | HybridCacheEntryFlags.DisableLocalCacheWrite",
                Place(context.ContainingSymbol),
                ProbeFlagsDropIn);
        }

        private static bool IsNestedFlagsBinary(IBinaryOperation binary, ImmutableArray<INamedTypeSymbol> flagsTypes) =>
            RoslynUnwrap.FirstConsumingParent(binary) is IBinaryOperation { OperatorKind: BinaryOperatorKind.Or, ConstantValue.HasValue: true } parent
            && MatchesAny(flagsTypes, parent.Type);
    }
}
