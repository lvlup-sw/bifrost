// =============================================================================
// <copyright file="ConcurrentMutationAndOrderingRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Linq;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI018 (U-10, U-16): bans (1) split <c>TryGetValue</c> + single-key <c>TryRemove(key, out _)</c>
/// on <c>ConcurrentDictionary&lt;,&gt;</c> (require value-comparing <c>TryRemove(KeyValuePair.Create(k, expected))</c>);
/// (2) cross-thread <c>volatile bool</c> dirty/wake flags outside <c>MonotonicWakeSignal</c>;
/// and (3) unordered <c>.First()</c> / <c>.FirstOrDefault()</c> tie-breaking directly over
/// <c>Dictionary&lt;,&gt;</c>, <c>HashSet&lt;&gt;</c>, or <c>ConcurrentDictionary&lt;,&gt;</c>
/// without explicit ordering (<c>OrderBy</c>/<c>MaxBy</c>/<c>MinBy</c>).
/// </summary>
internal static class ConcurrentMutationAndOrderingRule
{
    /// <summary>Registers BFI018 for one compilation.</summary>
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
        _ = problems;
        var owners = new HashSet<string>(scope.Owners, StringComparer.Ordinal);

        start.RegisterSymbolAction(
            context => CheckVolatileBoolField(context, (IFieldSymbol)context.Symbol, owners, scope.EntryPoint, reporter),
            SymbolKind.Field);
        start.RegisterOperationAction(
            context => CheckInvocation(context, (IInvocationOperation)context.Operation, owners, symbols, scope.EntryPoint, reporter),
            OperationKind.Invocation);
    }

    private static void CheckVolatileBoolField(
        SymbolAnalysisContext context,
        IFieldSymbol field,
        HashSet<string> owners,
        string entryPoint,
        RuleReporter reporter)
    {
        if (!field.IsVolatile
            || field.Type.SpecialType != SpecialType.System_Boolean
            || TypeNames.EnclosingIn(field, owners) is not null)
        {
            return;
        }

        if (field.ContainingType?.Name == "MonotonicWakeSignal")
        {
            return;
        }

        var name = field.Name;
        var looksLikeWakeOrDirty =
            name.IndexOf("dirty", StringComparison.OrdinalIgnoreCase) >= 0
            || name.IndexOf("wake", StringComparison.OrdinalIgnoreCase) >= 0
            || name.IndexOf("queued", StringComparison.OrdinalIgnoreCase) >= 0
            || name.IndexOf("pending", StringComparison.OrdinalIgnoreCase) >= 0
            || name.IndexOf("scheduled", StringComparison.OrdinalIgnoreCase) >= 0
            || name.IndexOf("signaled", StringComparison.OrdinalIgnoreCase) >= 0;
        if (!looksLikeWakeOrDirty)
        {
            return;
        }

        var location = field.Locations.FirstOrDefault() ?? Location.None;
        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.ConcurrentMutationAndOrdering,
            location,
            "volatile bool " + field.Name,
            field.ContainingType?.Name ?? "type",
            "MonotonicWakeSignal (" + entryPoint + ")");
    }

    private static void CheckInvocation(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        HashSet<string> owners,
        BfiSymbolCache symbols,
        string entryPoint,
        RuleReporter reporter)
    {
        if (TypeNames.EnclosingIn(context.ContainingSymbol, owners) is not null)
        {
            return;
        }

        var target = invocation.TargetMethod;

        // 1. Unordered .First() / .FirstOrDefault() on Dictionary / HashSet / ConcurrentDictionary.
        if ((target.Name == "First" || target.Name == "FirstOrDefault")
            && BfiSymbolCache.IsOriginal(target.ContainingType, symbols.Enumerable)
            && invocation.Arguments.Length >= 1
            && IsUnorderedHashCollection(invocation.Arguments[0].Value, symbols))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.ConcurrentMutationAndOrdering,
                invocation.Syntax.GetLocation(),
                "Enumerable." + target.Name + " over unordered hash collection",
                context.ContainingSymbol?.Name ?? "caller",
                "explicit MaxBy/MinBy/OrderBy key (" + entryPoint + ")");
            return;
        }

        // 2. Split TryGetValue + single-key TryRemove(key, out _) on the same ConcurrentDictionary in the same block.
        if (target.Name == "TryRemove"
            && BfiSymbolCache.IsOriginal(target.ContainingType, symbols.ConcurrentDictionary)
            && target.Parameters.Length == 2
            && target.Parameters[1].RefKind == RefKind.Out
            && invocation.Instance is not null
            && PrecededByTryGetValueOnSameReceiver(invocation))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.ConcurrentMutationAndOrdering,
                invocation.Syntax.GetLocation(),
                "ConcurrentDictionary.TryGetValue + single-key TryRemove",
                context.ContainingSymbol?.Name ?? "caller",
                "value-comparing TryRemove(KeyValuePair.Create(key, expected)) (" + entryPoint + ")");
        }
    }

    private static bool IsUnorderedHashCollection(IOperation source, BfiSymbolCache symbols)
    {
        while (source is IConversionOperation conversion)
        {
            source = conversion.Operand;
        }

        // Allow through .Values / .Keys on unordered dictionaries.
        if (source is IPropertyReferenceOperation prop
            && (prop.Property.Name == "Values" || prop.Property.Name == "Keys")
            && prop.Instance is not null)
        {
            source = prop.Instance;
            while (source is IConversionOperation conv)
            {
                source = conv.Operand;
            }
        }

        // Allow through .Where(...) chained directly over an unordered dictionary/set without ordering.
        if (source is IInvocationOperation { TargetMethod.Name: "Where" } whereCall
            && BfiSymbolCache.IsOriginal(whereCall.TargetMethod.ContainingType, symbols.Enumerable)
            && whereCall.Arguments.Length >= 1)
        {
            return IsUnorderedHashCollection(whereCall.Arguments[0].Value, symbols);
        }

        var type = source.Type;
        return BfiSymbolCache.IsOriginal(type, symbols.Dictionary)
            || BfiSymbolCache.IsOriginal(type, symbols.HashSet)
            || BfiSymbolCache.IsOriginal(type, symbols.ConcurrentDictionary);
    }

    private static bool PrecededByTryGetValueOnSameReceiver(IInvocationOperation tryRemove)
    {
        var receiverSymbol = ExtractReceiverSymbol(tryRemove.Instance);
        if (receiverSymbol is null || tryRemove.SemanticModel is null)
        {
            return false;
        }

        var model = tryRemove.SemanticModel;
        for (var node = tryRemove.Syntax.Parent; node is not null; node = node.Parent)
        {
            if (node is AnonymousFunctionExpressionSyntax or LocalFunctionStatementSyntax)
            {
                break;
            }

            if (node is IfStatementSyntax ifStmt
                && ifStmt.Statement.Span.Contains(tryRemove.Syntax.Span)
                && ContainsTryGetValueCall(ifStmt.Condition, receiverSymbol, model))
            {
                return true;
            }

            if (node is BlockSyntax block)
            {
                foreach (var statement in block.Statements)
                {
                    if (statement.SpanStart >= tryRemove.Syntax.SpanStart)
                    {
                        break;
                    }

                    if (ContainsTryGetValueCall(statement, receiverSymbol, model))
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    private static bool ContainsTryGetValueCall(SyntaxNode scope, ISymbol receiverSymbol, SemanticModel model)
    {
        foreach (var call in scope.DescendantNodesAndSelf().OfType<InvocationExpressionSyntax>())
        {
            if (call.Expression is MemberAccessExpressionSyntax { Name.Identifier.ValueText: "TryGetValue" } access
                && SymbolEqualityComparer.Default.Equals(model.GetSymbolInfo(access.Expression).Symbol, receiverSymbol))
            {
                return true;
            }
        }

        return false;
    }

    private static ISymbol? ExtractReceiverSymbol(IOperation? op)
    {
        while (op is IConversionOperation conv)
        {
            op = conv.Operand;
        }

        return op switch
        {
            ILocalReferenceOperation local => local.Local,
            IParameterReferenceOperation param => param.Parameter,
            IFieldReferenceOperation field => field.Field,
            IPropertyReferenceOperation prop => prop.Property,
            _ => null,
        };
    }
}
