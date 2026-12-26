// =============================================================================
// <copyright file="ReservationAndConnectionScopeRule.cs" company="Levelup Software">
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
/// BFI011 (U-14, U-18): rejects (1) any call returning <c>SlotReservation</c> or a
/// <c>[MustScopeResource]</c> type that is neither bound to <c>using</c>/<c>await using</c> nor
/// directly returned/transferred, and (2) lexical nested <c>OpenConnectionAsync</c> /
/// <c>OpenConnection</c> calls while an outer <c>NpgsqlConnection</c> local is live in scope.
/// </summary>
internal static class ReservationAndConnectionScopeRule
{
    private const string MustScopeAttribute = "Bifrost.Conventions.MustScopeResourceAttribute";

    /// <summary>Registers BFI011 for one compilation.</summary>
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
        var scopedTypes = new HashSet<string>(scope.ScopedResources, StringComparer.Ordinal);
        start.RegisterOperationAction(
            context => CheckInvocation(context, (IInvocationOperation)context.Operation, scopedTypes, symbols, scope.EntryPoint, reporter),
            OperationKind.Invocation);
        start.RegisterOperationAction(
            context => CheckObjectCreation(context, (IObjectCreationOperation)context.Operation, scopedTypes, scope.EntryPoint, reporter),
            OperationKind.ObjectCreation);
    }

    private static void CheckInvocation(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        HashSet<string> scopedTypes,
        BfiSymbolCache symbols,
        string entryPoint,
        RuleReporter reporter)
    {
        if (IsMustScopeType(invocation.Type, scopedTypes) && !IsProperlyScopedOrTransferred(invocation))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.ReservationAndConnectionScope,
                invocation.Syntax.GetLocation(),
                invocation.Type!.Name,
                context.ContainingSymbol?.Name ?? "caller",
                entryPoint);
        }

        if ((invocation.TargetMethod.Name == "OpenConnectionAsync" || invocation.TargetMethod.Name == "OpenConnection")
            && (BfiSymbolCache.IsOriginal(invocation.TargetMethod.ContainingType, symbols.NpgsqlDataSource)
                || BfiSymbolCache.IsOriginal(invocation.Type, symbols.NpgsqlConnection)
                || (invocation.Type is INamedTypeSymbol taskType && taskType.TypeArguments.Length == 1
                    && BfiSymbolCache.IsOriginal(taskType.TypeArguments[0], symbols.NpgsqlConnection))))
        {
            if (HasLiveOuterConnectionLocal(invocation.Syntax, invocation.SemanticModel!, symbols))
            {
                reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.ReservationAndConnectionScope,
                    invocation.Syntax.GetLocation(),
                    invocation.TargetMethod.Name,
                    context.ContainingSymbol?.Name ?? "caller",
                    "pass the existing WorkflowConnectionScope instead of opening a nested pooled connection");
            }
        }
    }

    private static void CheckObjectCreation(
        OperationAnalysisContext context,
        IObjectCreationOperation creation,
        HashSet<string> scopedTypes,
        string entryPoint,
        RuleReporter reporter)
    {
        if (IsMustScopeType(creation.Type, scopedTypes) && !IsProperlyScopedOrTransferred(creation))
        {
            reporter.Report(
                context.ReportDiagnostic,
                BfiCatalog.ReservationAndConnectionScope,
                creation.Syntax.GetLocation(),
                creation.Type!.Name,
                context.ContainingSymbol?.Name ?? "caller",
                entryPoint);
        }
    }

    private static bool IsMustScopeType(ITypeSymbol? type, HashSet<string> scopedTypes)
    {
        if (type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } nullable)
        {
            type = nullable.TypeArguments[0];
        }

        if (type is not INamedTypeSymbol named)
        {
            return false;
        }

        var def = named.OriginalDefinition;
        return def.Name == "SlotReservation"
            || scopedTypes.Contains(TypeNames.FullName(def))
            || TypeNames.Attribute(def, MustScopeAttribute) is not null;
    }

    private static bool IsProperlyScopedOrTransferred(IOperation operation)
    {
        var current = operation.Parent;
        while (current is IConversionOperation or IAwaitOperation or IConditionalOperation)
        {
            current = current.Parent;
        }

        switch (current)
        {
            case IReturnOperation:
            case IArgumentOperation:
            case IFieldInitializerOperation:
            case IPropertyInitializerOperation:
            case IUsingOperation:
            case IUsingDeclarationOperation:
                return true;
            case IVariableInitializerOperation initializer:
                var declarator = initializer.Parent;
                var declaration = declarator?.Parent;
                if (declaration?.Parent is IUsingDeclarationOperation or IUsingOperation)
                {
                    return true;
                }

                if (declaration?.Syntax.Parent is LocalDeclarationStatementSyntax localDecl && !localDecl.UsingKeyword.IsKind(SyntaxKind.None))
                {
                    return true;
                }

                if (declaration?.Syntax.Parent is UsingStatementSyntax)
                {
                    return true;
                }

                return false;
            default:
                return false;
        }
    }

    private static bool HasLiveOuterConnectionLocal(SyntaxNode openCall, SemanticModel model, BfiSymbolCache symbols)
    {
        if (symbols.NpgsqlConnection is null)
        {
            return false;
        }

        var innerReceiver = ExtractOpenReceiverSymbol(openCall, model);
        for (var node = openCall.Parent; node is not null; node = node.Parent)
        {
            if (node is UsingStatementSyntax usingStmt
                && usingStmt.Declaration is { } decl
                && IsConnectionType(model.GetTypeInfo(decl.Type).Type, symbols)
                && !decl.Span.Contains(openCall.Span)
                && MatchesOuterReceiver(decl, innerReceiver, model))
            {
                return true;
            }

            if (node is BlockSyntax block)
            {
                foreach (var statement in block.Statements)
                {
                    if (statement.SpanStart >= openCall.SpanStart || statement.Span.Contains(openCall.Span))
                    {
                        break;
                    }

                    if (statement is LocalDeclarationStatementSyntax localDecl
                        && !localDecl.UsingKeyword.IsKind(SyntaxKind.None)
                        && IsConnectionType(model.GetTypeInfo(localDecl.Declaration.Type).Type, symbols)
                        && MatchesOuterReceiver(localDecl.Declaration, innerReceiver, model))
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    private static bool MatchesOuterReceiver(VariableDeclarationSyntax declaration, ISymbol? innerReceiver, SemanticModel model)
    {
        if (innerReceiver is null)
        {
            return true;
        }

        foreach (var variable in declaration.Variables)
        {
            var initExpr = variable.Initializer?.Value;
            if (initExpr is AwaitExpressionSyntax awaited)
            {
                initExpr = awaited.Expression;
            }

            var outerReceiver = initExpr is not null ? ExtractOpenReceiverSymbol(initExpr, model) : null;
            if (outerReceiver is null || SymbolEqualityComparer.Default.Equals(outerReceiver, innerReceiver))
            {
                return true;
            }
        }

        return false;
    }

    private static ISymbol? ExtractOpenReceiverSymbol(SyntaxNode expr, SemanticModel model)
    {
        if (expr is InvocationExpressionSyntax { Expression: MemberAccessExpressionSyntax access })
        {
            return model.GetSymbolInfo(access.Expression).Symbol;
        }

        return null;
    }

    private static bool IsConnectionType(ITypeSymbol? type, BfiSymbolCache symbols)
    {
        if (type is null)
        {
            return false;
        }

        if (BfiSymbolCache.IsOriginal(type, symbols.NpgsqlConnection))
        {
            return true;
        }

        return type.Name == "WorkflowConnectionScope";
    }
}
