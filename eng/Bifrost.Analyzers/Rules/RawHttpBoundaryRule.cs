// =============================================================================
// <copyright file="RawHttpBoundaryRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI012 (U-15, U-19): bans raw <c>HttpRequestJsonExtensions.ReadFromJsonAsync</c>,
/// <c>JsonSerializer.DeserializeAsync(HttpRequest.Body, ...)</c>, <c>new HttpRequestMessage</c>,
/// and <c>new HttpClient</c> outside <c>BoundedIngress</c> and <c>Http2RelayClient</c>.
/// </summary>
internal static class RawHttpBoundaryRule
{
    /// <summary>Registers BFI012 for one compilation.</summary>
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
        start.RegisterOperationAction(
            context => CheckInvocation(context, (IInvocationOperation)context.Operation, owners, symbols, scope.EntryPoint, reporter),
            OperationKind.Invocation);
        start.RegisterOperationAction(
            context => CheckCreation(context, (IObjectCreationOperation)context.Operation, owners, symbols, scope.EntryPoint, reporter),
            OperationKind.ObjectCreation);
    }

    private static void CheckInvocation(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        HashSet<string> owners,
        BfiSymbolCache symbols,
        string entryPoint,
        RuleReporter reporter)
    {
        if (IsAllowedOwner(context.ContainingSymbol, owners))
        {
            return;
        }

        var method = invocation.TargetMethod;
        if (method.Name == "ReadFromJsonAsync"
            && (BfiSymbolCache.IsOriginal(method.ContainingType, symbols.HttpRequestJsonExtensions)
                || method.ContainingType.Name == "HttpRequestJsonExtensions"))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.RawHttpBoundary,
                invocation.Syntax.GetLocation(),
                "ReadFromJsonAsync",
                context.ContainingSymbol?.ContainingType?.Name ?? "caller",
                entryPoint);
            return;
        }

        if (method.Name == "DeserializeAsync"
            && BfiSymbolCache.IsOriginal(method.ContainingType, symbols.JsonSerializer)
            && invocation.Arguments.Length > 0
            && ReferencesHttpRequestBody(invocation.Arguments[0].Value, symbols))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.RawHttpBoundary,
                invocation.Syntax.GetLocation(),
                "JsonSerializer.DeserializeAsync(HttpRequest.Body)",
                context.ContainingSymbol?.ContainingType?.Name ?? "caller",
                entryPoint);
        }
    }

    private static void CheckCreation(
        OperationAnalysisContext context,
        IObjectCreationOperation creation,
        HashSet<string> owners,
        BfiSymbolCache symbols,
        string entryPoint,
        RuleReporter reporter)
    {
        if (IsAllowedOwner(context.ContainingSymbol, owners))
        {
            return;
        }

        if (BfiSymbolCache.IsOriginal(creation.Type, symbols.HttpClient)
            || BfiSymbolCache.IsOriginal(creation.Type, symbols.HttpRequestMessage))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.RawHttpBoundary,
                creation.Syntax.GetLocation(),
                "new " + creation.Type!.Name,
                context.ContainingSymbol?.ContainingType?.Name ?? "caller",
                entryPoint);
        }
    }

    private static bool IsAllowedOwner(ISymbol? symbol, HashSet<string> owners)
    {
        if (TypeNames.EnclosingIn(symbol, owners) is not null)
        {
            return true;
        }

        for (var type = symbol as INamedTypeSymbol ?? symbol?.ContainingType; type is not null; type = type.ContainingType)
        {
            if (type.Name == "BoundedIngress" || type.Name == "Http2RelayClient")
            {
                return true;
            }
        }

        return false;
    }

    private static bool ReferencesHttpRequestBody(IOperation operation, BfiSymbolCache symbols)
    {
        while (operation is IConversionOperation conversion)
        {
            operation = conversion.Operand;
        }

        return operation is IPropertyReferenceOperation prop
            && prop.Property.Name == "Body"
            && (BfiSymbolCache.IsOriginal(prop.Property.ContainingType, symbols.HttpRequest)
                || prop.Property.ContainingType.Name == "HttpRequest");
    }
}
