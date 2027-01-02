// =============================================================================
// <copyright file="OptimalDefaultsRule.cs" company="Levelup Software">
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
/// BFI034 (U-23): enforces optimal-by-default runtime options and batching substrates across Ring 1:
/// (1) bans fast-path or bounded-substrate opt-out boolean properties on configuration types;
/// (2) bans nullable or non-positive cache capacity properties on configuration types; and
/// (3) bans degenerate <c>GroupCommitLane&lt;TIn, TOut&gt;</c> constructor defaults or single-item/zero-linger call sites.
/// </summary>
internal static class OptimalDefaultsRule
{
    private const string GroupCommitLaneFullName = "Bifrost.Durable.Workflow.Kernel.GroupCommitLane";
    private const string TimeSpanFullName = "System.TimeSpan";

    private static readonly HashSet<string> BannedToggleNames = new(StringComparer.Ordinal)
    {
        "UseBitFasterCache",
        "UseBoundedCache",
        "UseHybridCache",
        "UseFusionCache",
        "UseDistributedCache",
        "EnableHybridCache",
        "EnableFusionCache",
        "EnableQueryCache",
        "DisableQueryCache",
        "DisableDistributedCache",
        "EnableFusedStepSession",
        "EnableEagerAdmission",
        "EnableEagerOutcomeResume",
        "FuseContinuationInOutcomeTransaction",
        "AllowObserverOnFusedContinuation",
    };

    private static readonly string[] BannedTogglePrefixes =
    {
        "DisableFast",
        "DisableBatch",
        "DisableFused",
        "DisableBounded",
        "UseUnbounded",
        "UseLegacy",
        "FallbackToLegacy",
    };

    /// <summary>Gets the string list names read from the rule scope (none for BFI034).</summary>
    public static ImmutableArray<string> ListNames => ImmutableArray<string>.Empty;

    /// <summary>Gets the setting names read from the rule scope (none for BFI034).</summary>
    public static ImmutableArray<string> SettingNames => ImmutableArray<string>.Empty;

    /// <summary>Registers BFI034 for one compilation.</summary>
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
        var checks = new Checks(owners, scope.EntryPoint, reporter);

        start.RegisterSymbolAction(checks.CheckPropertySymbol, SymbolKind.Property);
        start.RegisterSymbolAction(checks.CheckMethodSymbol, SymbolKind.Method);
        start.RegisterOperationAction(checks.CheckPropertyInitializer, OperationKind.PropertyInitializer);
        start.RegisterOperationAction(checks.CheckObjectCreation, OperationKind.ObjectCreation);
        start.RegisterOperationAction(checks.CheckInvocation, OperationKind.Invocation);
    }

    private static bool IsConfigurationType(INamedTypeSymbol? type) =>
        type is not null
        && (type.Name.EndsWith("Options", StringComparison.Ordinal)
            || type.Name.EndsWith("Settings", StringComparison.Ordinal)
            || type.Name.EndsWith("Policy", StringComparison.Ordinal)
            || type.Name.EndsWith("Configuration", StringComparison.Ordinal));

    private static bool IsBifrostFusionCacheOptions(INamedTypeSymbol? type) =>
        type is { Name: "BifrostFusionCacheOptions" };

    private static bool IsBoundedCacheType(INamedTypeSymbol? type) =>
        RoslynSymbols.HasFullName(type, "Bifrost.Caching.BoundedCache");

    private static bool HasPropertySyntaxInitializer(IPropertySymbol property, System.Threading.CancellationToken cancellationToken) =>
        RoslynSymbols.TryGetFirstSyntax<Microsoft.CodeAnalysis.CSharp.Syntax.PropertyDeclarationSyntax>(property, cancellationToken, out var syntax)
        && syntax.Initializer is not null;

    private static bool IsBooleanTrueInitializer(IOperation operation) =>
        RoslynUnwrap.ImplicitConversions(operation) is { ConstantValue: { HasValue: true, Value: true } };

    private static bool IsForegroundMaintenanceArgument(IOperation operation)
    {
        var unwrapped = RoslynUnwrap.ImplicitConversions(operation);
        if (unwrapped is IFieldReferenceOperation { Field.Name: "Foreground" })
        {
            return true;
        }

        return unwrapped is { ConstantValue.HasValue: true }
            && TryConvertToInt64(unwrapped.ConstantValue.Value, out long raw)
            && raw == 0;
    }

    private static bool IsBooleanOrNullableBoolean(ITypeSymbol type) =>
        (RoslynSymbols.NullableValueType(type) ?? type).SpecialType == SpecialType.System_Boolean;

    private static bool IsForbiddenOptOutToggleName(string name)
    {
        if (BannedToggleNames.Contains(name))
        {
            return true;
        }

        if (StartsWithBannedPrefix(name))
        {
            return true;
        }

        return name.IndexOf("LegacyFallback", StringComparison.OrdinalIgnoreCase) >= 0
            || name.IndexOf("UnboundedCache", StringComparison.OrdinalIgnoreCase) >= 0;
    }

    private static bool StartsWithBannedPrefix(string name)
    {
        for (int i = 0; i < BannedTogglePrefixes.Length; i++)
        {
            if (name.StartsWith(BannedTogglePrefixes[i], StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsCacheCapacityPropertyName(string name) =>
        name.EndsWith("CacheSizeLimit", StringComparison.Ordinal)
        || name.EndsWith("CacheCapacity", StringComparison.Ordinal)
        || name.EndsWith("MaxCacheEntries", StringComparison.Ordinal);

    private static bool IsGroupCommitLaneType(INamedTypeSymbol? type) =>
        type is { Arity: 2 }
        && RoslynSymbols.HasFullName(type.OriginalDefinition, GroupCommitLaneFullName);

    private static IPropertySymbol? FirstConfigCacheCapacityProperty(ImmutableArray<IPropertySymbol> properties)
    {
        for (int i = 0; i < properties.Length; i++)
        {
            var property = properties[i];
            if (IsConfigurationType(property.ContainingType) && IsCacheCapacityPropertyName(property.Name))
            {
                return property;
            }
        }

        return null;
    }

    private static IPropertySymbol? FirstFusionDisableTaggingProperty(ImmutableArray<IPropertySymbol> properties)
    {
        for (int i = 0; i < properties.Length; i++)
        {
            var property = properties[i];
            if (property.Name == "DisableTagging" && IsBifrostFusionCacheOptions(property.ContainingType))
            {
                return property;
            }
        }

        return null;
    }

    private static bool IsNullOrNonPositiveInitializer(IOperation operation)
    {
        var unwrapped = RoslynUnwrap.ImplicitConversions(operation);
        if (unwrapped is null)
        {
            return false;
        }

        if (unwrapped is IDefaultValueOperation)
        {
            return true;
        }

        if (!unwrapped.ConstantValue.HasValue)
        {
            return false;
        }

        if (unwrapped.ConstantValue.Value is null)
        {
            return true;
        }

        return TryConvertToInt64(unwrapped.ConstantValue.Value, out long numeric) && numeric <= 0;
    }

    private static bool IsDegenerateBatchSize(IOperation operation)
    {
        var unwrapped = RoslynUnwrap.ImplicitConversions(operation);
        return unwrapped is { ConstantValue.HasValue: true }
            && TryConvertToInt64(unwrapped.ConstantValue.Value, out long count)
            && count <= 1;
    }

    private static bool IsNonPositiveNumericOperation(IOperation operation)
    {
        var unwrapped = RoslynUnwrap.ImplicitConversions(operation);
        return unwrapped is IDefaultValueOperation
            || (unwrapped is { ConstantValue.HasValue: true }
                && TryConvertToDouble(unwrapped.ConstantValue.Value, out double number)
                && number <= 0d);
    }

    private static bool IsNonPositiveTimeSpan(IOperation operation)
    {
        var unwrapped = RoslynUnwrap.ImplicitConversions(operation);
        if (unwrapped is null)
        {
            return false;
        }

        if (unwrapped is IDefaultValueOperation { Type: { } defaultType }
            && RoslynSymbols.HasFullName(RoslynSymbols.UnwrapNullable(defaultType), TimeSpanFullName))
        {
            return true;
        }

        if (unwrapped is IFieldReferenceOperation { Field: { Name: "Zero", ContainingType: { } fieldOwner } }
            && RoslynSymbols.HasFullName(fieldOwner, TimeSpanFullName))
        {
            return true;
        }

        if (unwrapped is IObjectCreationOperation { Type: { } createdType, Arguments: var ctorArgs }
            && RoslynSymbols.HasFullName(createdType, TimeSpanFullName))
        {
            return AllArgumentsNonPositive(ctorArgs);
        }

        return unwrapped is IInvocationOperation
            {
                TargetMethod: { Name: var methodName, ContainingType: { } targetOwner },
                Arguments.Length: 1
            } invocation
            && methodName.StartsWith("From", StringComparison.Ordinal)
            && RoslynSymbols.HasFullName(targetOwner, TimeSpanFullName)
            && IsNonPositiveNumericOperation(invocation.Arguments[0].Value);
    }

    private static bool AllArgumentsNonPositive(ImmutableArray<IArgumentOperation> arguments)
    {
        for (int i = 0; i < arguments.Length; i++)
        {
            if (!IsNonPositiveNumericOperation(arguments[i].Value))
            {
                return false;
            }
        }

        return true;
    }

    private static bool TryConvertToInt64(object? value, out long result)
    {
        switch (value)
        {
            case sbyte v:
                result = v;
                return true;
            case byte v:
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

    private static bool TryConvertToDouble(object? value, out double result)
    {
        if (TryConvertToInt64(value, out long integer))
        {
            result = integer;
            return true;
        }

        switch (value)
        {
            case float v:
                result = v;
                return true;
            case double v:
                result = v;
                return true;
            case decimal v:
                result = (double)v;
                return true;
            default:
                result = 0d;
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
        HashSet<string> owners,
        string entryPoint,
        RuleReporter reporter)
    {
        private readonly HashSet<string> owners = owners;
        private readonly string entryPoint = entryPoint;
        private readonly RuleReporter reporter = reporter;

        public void CheckPropertySymbol(SymbolAnalysisContext context)
        {
            if (context.Symbol is not IPropertySymbol property
                || property.IsImplicitlyDeclared
                || !IsConfigurationType(property.ContainingType)
                || TypeNames.EnclosingIn(property, this.owners) is not null)
            {
                return;
            }

            if (property.Name == "DisableTagging"
                && IsBifrostFusionCacheOptions(property.ContainingType)
                && !HasPropertySyntaxInitializer(property, context.CancellationToken))
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.OptimalDefaults,
                    RoslynSymbols.SourceLocationOrNone(property),
                    "BifrostFusionCacheOptions.DisableTagging missing '= true' default",
                    Place(property),
                    this.entryPoint);
            }

            if (IsBooleanOrNullableBoolean(property.Type) && IsForbiddenOptOutToggleName(property.Name))
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.OptimalDefaults,
                    RoslynSymbols.SourceLocationOrNone(property),
                    "fast-path opt-out toggle '" + property.Name + "'",
                    Place(property),
                    this.entryPoint);
            }

            if (!IsCacheCapacityPropertyName(property.Name) || RoslynSymbols.NullableValueType(property.Type) is null)
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.OptimalDefaults,
                RoslynSymbols.SourceLocationOrNone(property),
                "nullable unbounded cache capacity '" + property.Name + "'",
                Place(property),
                this.entryPoint);
        }

        public void CheckPropertyInitializer(OperationAnalysisContext context)
        {
            if (context.Operation is not IPropertyInitializerOperation initializer)
            {
                return;
            }

            var disableTagging = FirstFusionDisableTaggingProperty(initializer.InitializedProperties);
            if (disableTagging is not null
                && TypeNames.EnclosingIn(disableTagging, this.owners) is null
                && !IsBooleanTrueInitializer(initializer.Value))
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.OptimalDefaults,
                    initializer.Value.Syntax.GetLocation(),
                    "BifrostFusionCacheOptions.DisableTagging default != true",
                    Place(disableTagging),
                    this.entryPoint);
                return;
            }

            var property = FirstConfigCacheCapacityProperty(initializer.InitializedProperties);
            if (property is null
                || TypeNames.EnclosingIn(property, this.owners) is not null
                || !IsNullOrNonPositiveInitializer(initializer.Value))
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.OptimalDefaults,
                initializer.Value.Syntax.GetLocation(),
                "non-positive cache capacity default on '" + property.Name + "'",
                Place(property),
                this.entryPoint);
        }

        public void CheckMethodSymbol(SymbolAnalysisContext context)
        {
            if (context.Symbol is not IMethodSymbol method
                || method.IsImplicitlyDeclared
                || TypeNames.EnclosingIn(method, this.owners) is not null)
            {
                return;
            }

            if (method.Name == "Lfu" && IsBoundedCacheType(method.ContainingType))
            {
                this.CheckBoundedCacheLfuParameters(context, method);
                return;
            }

            if (method.MethodKind != MethodKind.Constructor || !IsGroupCommitLaneType(method.ContainingType))
            {
                return;
            }

            var parameters = method.Parameters;
            for (int i = 0; i < parameters.Length; i++)
            {
                this.CheckLaneConstructorParameter(context, method, parameters[i]);
            }
        }

        public void CheckObjectCreation(OperationAnalysisContext context)
        {
            if (context.Operation is not IObjectCreationOperation creation
                || !IsGroupCommitLaneType(creation.Type as INamedTypeSymbol)
                || TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
            {
                return;
            }

            var arguments = creation.Arguments;
            for (int i = 0; i < arguments.Length; i++)
            {
                this.CheckLaneCreationArgument(context, arguments[i]);
            }
        }

        public void CheckInvocation(OperationAnalysisContext context)
        {
            if (context.Operation is not IInvocationOperation invocation
                || invocation.TargetMethod.Name != "Lfu"
                || !IsBoundedCacheType(invocation.TargetMethod.ContainingType)
                || TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
            {
                return;
            }

            var arguments = invocation.Arguments;
            for (int i = 0; i < arguments.Length; i++)
            {
                this.CheckBoundedCacheLfuArgument(context, arguments[i]);
            }
        }

        private void CheckBoundedCacheLfuParameters(SymbolAnalysisContext context, IMethodSymbol method)
        {
            var parameters = method.Parameters;
            for (int i = 0; i < parameters.Length; i++)
            {
                var parameter = parameters[i];
                if (parameter.Name == "maintenance"
                    && parameter.HasExplicitDefaultValue
                    && TryConvertToInt64(parameter.ExplicitDefaultValue, out long raw)
                    && raw == 0)
                {
                    this.reporter.Report(
                        context.ReportDiagnostic,
                        BfiCatalog.OptimalDefaults,
                        RoslynSymbols.SourceLocationOrNone(parameter),
                        "BoundedCache.Lfu default CacheMaintenance.Foreground",
                        Place(method),
                        this.entryPoint);
                }
            }
        }

        private void CheckBoundedCacheLfuArgument(OperationAnalysisContext context, IArgumentOperation argument)
        {
            if (argument.ArgumentKind != ArgumentKind.Explicit
                || argument.Parameter is not { Name: "maintenance" }
                || !IsForegroundMaintenanceArgument(argument.Value))
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.OptimalDefaults,
                argument.Syntax.GetLocation(),
                "BoundedCache.Lfu(..., CacheMaintenance.Foreground)",
                Place(context.ContainingSymbol),
                this.entryPoint);
        }

        private void CheckLaneConstructorParameter(
            SymbolAnalysisContext context,
            IMethodSymbol constructor,
            IParameterSymbol parameter)
        {
            if (!parameter.HasExplicitDefaultValue)
            {
                return;
            }

            if (parameter.Name == "maxConcurrency"
                && TryConvertToInt64(parameter.ExplicitDefaultValue, out long concurrency)
                && concurrency < 2)
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.OptimalDefaults,
                    RoslynSymbols.SourceLocationOrNone(parameter),
                    "GroupCommitLane default maxConcurrency < 2",
                    Place(constructor),
                    this.entryPoint);
            }

            if (parameter.Name != "maxBatchSize"
                || !TryConvertToInt64(parameter.ExplicitDefaultValue, out long batchSize)
                || batchSize >= 16)
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.OptimalDefaults,
                RoslynSymbols.SourceLocationOrNone(parameter),
                "GroupCommitLane default maxBatchSize < 16",
                Place(constructor),
                this.entryPoint);
        }

        private void CheckLaneCreationArgument(
            OperationAnalysisContext context,
            IArgumentOperation argument)
        {
            if (argument.ArgumentKind != ArgumentKind.Explicit || argument.Parameter is not { } parameter)
            {
                return;
            }

            if (parameter.Name == "maxBatchSize" && IsDegenerateBatchSize(argument.Value))
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.OptimalDefaults,
                    argument.Syntax.GetLocation(),
                    "GroupCommitLane maxBatchSize <= 1",
                    Place(context.ContainingSymbol),
                    this.entryPoint);
            }

            if (parameter.Name != "maxLinger" || !IsNonPositiveTimeSpan(argument.Value))
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.OptimalDefaults,
                argument.Syntax.GetLocation(),
                "GroupCommitLane maxLinger <= TimeSpan.Zero",
                Place(context.ContainingSymbol),
                this.entryPoint);
        }
    }
}
