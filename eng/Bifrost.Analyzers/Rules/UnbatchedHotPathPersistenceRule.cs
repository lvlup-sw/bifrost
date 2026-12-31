// =============================================================================
// <copyright file="UnbatchedHotPathPersistenceRule.cs" company="Levelup Software">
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
/// BFI028 (U-21): rejects unbatched single-row persistence calls inside <c>[HotExecutionPath]</c>
/// callables outside enrolled <c>GroupCommitLane</c> owners. Any call to a method marked
/// <c>[SingleRowStoreCommand]</c> or raw <c>NpgsqlCommand</c>/<c>NpgsqlBatch</c> execution from a
/// hot execution path must route through <c>GroupCommitLane&lt;TIn, TOut&gt;</c>.
/// </summary>
internal static class UnbatchedHotPathPersistenceRule
{
    private const string HotExecutionPathAttribute = "Bifrost.Conventions.HotExecutionPathAttribute";
    private const string SingleRowStoreCommandAttribute = "Bifrost.Conventions.SingleRowStoreCommandAttribute";

    private static readonly HashSet<string> RawExecuteMethods = new(StringComparer.Ordinal)
    {
        "ExecuteNonQuery",
        "ExecuteNonQueryAsync",
        "ExecuteReader",
        "ExecuteReaderAsync",
        "ExecuteScalar",
        "ExecuteScalarAsync",
    };

    private static readonly HashSet<string> RawNpgsqlCommandTypes = new(StringComparer.Ordinal)
    {
        "Npgsql.NpgsqlCommand",
        "Npgsql.NpgsqlBatch",
    };

    /// <summary>Gets the string list names read from the rule scope (none for BFI028).</summary>
    public static ImmutableArray<string> ListNames => ImmutableArray<string>.Empty;

    /// <summary>Gets the setting names read from the rule scope (none for BFI028).</summary>
    public static ImmutableArray<string> SettingNames => ImmutableArray<string>.Empty;

    /// <summary>Registers BFI028 for one compilation.</summary>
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
        start.RegisterOperationAction(
            context => CheckInvocation(context, (IInvocationOperation)context.Operation, owners, scope.EntryPoint, reporter),
            OperationKind.Invocation);
    }

    private static void CheckInvocation(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        HashSet<string> owners,
        string entryPoint,
        RuleReporter reporter)
    {
        if (context.ContainingSymbol is not IMethodSymbol caller
            || IsOwner(caller.ContainingType, owners))
        {
            return;
        }

        var target = invocation.TargetMethod;
        if (IsUnscopedBatchFenceCall(caller, target))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.UnbatchedHotPathPersistence,
                invocation.Syntax.GetLocation(),
                FormatMember(target),
                FormatMember(caller),
                "EnterFenceAsync(cancellationToken, tenants, scopes)");
            return;
        }

        if (!IsHotExecutionPath(caller, invocation) || !IsForbiddenSingleRowPersistence(target))
        {
            return;
        }

        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.UnbatchedHotPathPersistence,
            invocation.Syntax.GetLocation(),
            FormatMember(target),
            FormatMember(caller),
            entryPoint);
    }

    private static bool IsUnscopedBatchFenceCall(IMethodSymbol caller, IMethodSymbol target) =>
        target.Name == "EnterFenceAsync"
        && target.Parameters.Length == 1
        && HasReadOnlyMemoryParameter(caller);

    private static bool HasReadOnlyMemoryParameter(IMethodSymbol caller)
    {
        foreach (var parameter in caller.Parameters)
        {
            if (parameter.Type is INamedTypeSymbol named
                && named.IsGenericType
                && TypeNames.FullName(named.OriginalDefinition) == "System.ReadOnlyMemory`1")
            {
                return true;
            }
        }

        return false;
    }

    private static string FormatMember(IMethodSymbol method) =>
        method.ContainingType is { } containing
            ? TypeNames.FullName(containing) + "." + method.Name
            : method.Name;

    private static bool IsOwner(INamedTypeSymbol? type, HashSet<string> owners)
    {
        for (var current = type; current is not null; current = current.ContainingType)
        {
            if (owners.Contains(TypeNames.FullName(current)))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsHotExecutionPath(IMethodSymbol caller, IOperation invocation)
    {
        if (TypeNames.Attribute(caller, HotExecutionPathAttribute) is not null)
        {
            return true;
        }

        for (var ancestor = invocation.Parent; ancestor is not null; ancestor = ancestor.Parent)
        {
            if (ancestor is ILocalFunctionOperation localFunction
                && TypeNames.Attribute(localFunction.Symbol, HotExecutionPathAttribute) is not null)
            {
                return true;
            }
        }

        for (var current = caller.ContainingType; current is not null; current = current.ContainingType)
        {
            if (TypeNames.Attribute(current, HotExecutionPathAttribute) is not null)
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsForbiddenSingleRowPersistence(IMethodSymbol target)
    {
        if (TypeNames.Attribute(target, SingleRowStoreCommandAttribute) is not null)
        {
            return true;
        }

        return target.ContainingType is { } declaring
            && RawNpgsqlCommandTypes.Contains(TypeNames.FullName(declaring))
            && RawExecuteMethods.Contains(target.Name);
    }
}
