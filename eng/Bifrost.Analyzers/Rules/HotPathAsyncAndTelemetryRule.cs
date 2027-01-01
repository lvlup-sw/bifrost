// =============================================================================
// <copyright file="HotPathAsyncAndTelemetryRule.cs" company="Levelup Software">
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
/// BFI030 (U-22): enforces hot-path async and telemetry discipline:
/// (1) bans <c>ConfigureAwaitOptions.ForceYielding</c> and <c>Task.Yield()</c> outside explicit
/// scheduler/sleep owners (<c>yieldOwners</c>);
/// (2) bans <c>private async Task&lt;T&gt;</c> helpers inside configured hot runner/kernel types
/// (<c>hotAsyncTypes</c>; require <c>ValueTask&lt;T&gt;</c> or synchronous helpers); and
/// (3) bans unguarded value-type boxing in <c>Activity.SetTag</c> (require an
/// <c>IsAllDataRequested</c> guard).
/// </summary>
internal static class HotPathAsyncAndTelemetryRule
{
    /// <summary>The list of types permitted to force scheduler yields.</summary>
    internal const string YieldOwners = "yieldOwners";

    /// <summary>The list of hot runner/kernel types forbidden from declaring <c>private async Task&lt;T&gt;</c> helpers.</summary>
    internal const string HotAsyncTypes = "hotAsyncTypes";

    /// <summary>Gets the string list names read from the rule scope.</summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray.Create(YieldOwners, HotAsyncTypes);

    /// <summary>Gets the setting names read from the rule scope (none for BFI030).</summary>
    public static ImmutableArray<string> SettingNames => ImmutableArray<string>.Empty;

    /// <summary>Registers BFI030 for one compilation.</summary>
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
        var yieldOwners = new HashSet<string>(scope.List(YieldOwners), StringComparer.Ordinal);
        var hotAsyncTypes = new HashSet<string>(scope.List(HotAsyncTypes), StringComparer.Ordinal);
        var checks = new Checks(yieldOwners, hotAsyncTypes, reporter);
        start.RegisterOperationAction(checks.CheckFieldReference, OperationKind.FieldReference);
        start.RegisterOperationAction(checks.CheckInvocation, OperationKind.Invocation);
        if (hotAsyncTypes.Count > 0)
        {
            start.RegisterSymbolAction(checks.CheckMethod, SymbolKind.Method);
        }
    }

    private sealed class Checks(HashSet<string> yieldOwners, HashSet<string> hotAsyncTypes, RuleReporter reporter)
    {
        private readonly HashSet<string> yieldOwners = yieldOwners;
        private readonly HashSet<string> hotAsyncTypes = hotAsyncTypes;
        private readonly RuleReporter reporter = reporter;

        public void CheckFieldReference(OperationAnalysisContext context)
        {
            var reference = (IFieldReferenceOperation)context.Operation;
            if (reference.Field.Name != "ForceYielding"
                || reference.Field.ContainingType is not { } containing
                || TypeNames.FullName(containing) != "System.Threading.Tasks.ConfigureAwaitOptions"
                || TypeNames.EnclosingIn(context.ContainingSymbol, this.yieldOwners) is not null)
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.HotPathAsyncAndTelemetry,
                reference.Syntax.GetLocation(),
                "ConfigureAwaitOptions.ForceYielding",
                Place(context.ContainingSymbol),
                "an explicit scheduler owner or synchronous continuation");
        }

        public void CheckInvocation(OperationAnalysisContext context)
        {
            var invocation = (IInvocationOperation)context.Operation;
            var method = invocation.TargetMethod;
            if (method.Name == "Yield"
                && method.ContainingType is { } taskType
                && TypeNames.FullName(taskType) == "System.Threading.Tasks.Task"
                && TypeNames.EnclosingIn(context.ContainingSymbol, this.yieldOwners) is null)
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.HotPathAsyncAndTelemetry,
                    invocation.Syntax.GetLocation(),
                    "Task.Yield()",
                    Place(context.ContainingSymbol),
                    "an explicit scheduler owner or synchronous continuation");
                return;
            }

            if (method.Name == "SetTag"
                && method.ContainingType is { } activityType
                && TypeNames.FullName(activityType) == "System.Diagnostics.Activity"
                && HasBoxedValueTypeTagArgument(invocation)
                && !IsGuardedByIsAllDataRequested(invocation))
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.HotPathAsyncAndTelemetry,
                    invocation.Syntax.GetLocation(),
                    "unguarded Activity.SetTag(string, valueType)",
                    Place(context.ContainingSymbol),
                    "if (activity is { IsAllDataRequested: true })");
            }
        }

        public void CheckMethod(SymbolAnalysisContext context)
        {
            var method = (IMethodSymbol)context.Symbol;
            if (!method.IsAsync
                || method.DeclaredAccessibility != Accessibility.Private
                || !IsGenericTaskReturn(method.ReturnType)
                || TypeNames.EnclosingIn(method, this.hotAsyncTypes) is null)
            {
                return;
            }

            this.reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.HotPathAsyncAndTelemetry,
                RoslynSymbols.SourceLocationOrNone(method),
                "private async Task<T> helper '" + method.Name + "'",
                Place(method),
                "ValueTask<T> or a private static synchronous helper");
        }
    }

    private static bool IsGenericTaskReturn(ITypeSymbol returnType) =>
        returnType is INamedTypeSymbol { IsGenericType: true } named
        && TypeNames.FullName(named.OriginalDefinition) == "System.Threading.Tasks.Task`1";

    private static bool HasBoxedValueTypeTagArgument(IInvocationOperation invocation)
    {
        if (invocation.Arguments.Length < 2)
        {
            return false;
        }

        var valueArg = invocation.Arguments[1].Value;
        if (valueArg is not IConversionOperation conversion)
        {
            return false;
        }

        var operandType = conversion.Operand.Type;
        return operandType is { IsValueType: true }
            && conversion.Type is { SpecialType: SpecialType.System_Object };
    }

    private static bool IsGuardedByIsAllDataRequested(IInvocationOperation invocation)
    {
        for (var current = invocation.Parent; current is not null; current = current.Parent)
        {
            if (current is IConditionalOperation conditional && MentionsIsAllDataRequested(conditional.Condition))
            {
                return true;
            }

            if (current is IBlockOperation block && PrecedingStatementGuardsIsAllDataRequested(block, invocation))
            {
                return true;
            }
        }

        return false;
    }

    private static bool PrecedingStatementGuardsIsAllDataRequested(IBlockOperation block, IInvocationOperation invocation)
    {
        int callStart = invocation.Syntax.SpanStart;
        foreach (var statement in block.Operations)
        {
            if (statement.Syntax.SpanStart >= callStart)
            {
                break;
            }

            if (statement is IConditionalOperation { WhenFalse: null } guard
                && MentionsIsAllDataRequested(guard.Condition)
                && IsExitingGuard(guard.WhenTrue))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsExitingGuard(IOperation operation)
    {
        if (operation is IReturnOperation or IThrowOperation or IBranchOperation)
        {
            return true;
        }

        if (operation is not IBlockOperation { Operations.Length: > 0 } block)
        {
            return false;
        }

        var last = block.Operations[block.Operations.Length - 1];
        return last is IReturnOperation or IThrowOperation or IBranchOperation;
    }

    private static bool MentionsIsAllDataRequested(IOperation? operation)
    {
        if (operation is null)
        {
            return false;
        }

        foreach (var node in operation.DescendantsAndSelf())
        {
            if (node is IPropertyReferenceOperation prop && prop.Property.Name == "IsAllDataRequested")
            {
                return true;
            }

            if (node is IPropertySubpatternOperation subpattern
                && subpattern.Member is IPropertyReferenceOperation subProp
                && subProp.Property.Name == "IsAllDataRequested")
            {
                return true;
            }
        }

        return false;
    }

    private static string Place(ISymbol? symbol)
    {
        if (symbol is null)
        {
            return "this code";
        }

        return symbol.ContainingType is { } type ? TypeNames.FullName(type) + "." + symbol.Name : symbol.Name;
    }
}
