// =============================================================================
// <copyright file="ReservationAndConnectionScopeRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI011 (U-14, U-18, U-21): checks the ownership of every disposable or marked resource with
/// <see cref="ResourceOwnership"/> and rejects lexically nested <c>OpenConnectionAsync</c> /
/// <c>OpenConnection</c> calls while an outer <c>NpgsqlConnection</c> local is live in scope.
/// </summary>
internal static class ReservationAndConnectionScopeRule
{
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
        var ownership = new ResourceOwnership(symbols, scopedTypes, reporter, scope.EntryPoint);
        start.RegisterOperationAction(
            ownership.Check,
            OperationKind.Invocation,
            OperationKind.ObjectCreation,
            OperationKind.TypeParameterObjectCreation,
            OperationKind.Await);
        start.RegisterOperationAction(
            context => CheckConnection(context, (IInvocationOperation)context.Operation, symbols, reporter),
            OperationKind.Invocation);
    }

    private static void CheckConnection(
        OperationAnalysisContext context,
        IInvocationOperation invocation,
        BfiSymbolCache symbols,
        RuleReporter reporter)
    {
        if (invocation.TargetMethod.Name is not ("OpenConnectionAsync" or "OpenConnection")
            || invocation.SemanticModel is not { } model
            || !OpensConnection(invocation, symbols)
            || !HasLiveOuterConnectionLocal(invocation.Syntax, model, symbols))
        {
            return;
        }

        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.ReservationAndConnectionScope,
            invocation.Syntax.GetLocation(),
            invocation.TargetMethod.Name,
            context.ContainingSymbol?.Name ?? "caller",
            "pass the existing WorkflowConnectionScope instead of opening a nested pooled connection");
    }

    private static bool OpensConnection(IInvocationOperation invocation, BfiSymbolCache symbols) =>
        BfiSymbolCache.IsOriginal(invocation.TargetMethod.ContainingType, symbols.NpgsqlDataSource)
        || BfiSymbolCache.IsOriginal(invocation.Type, symbols.NpgsqlConnection)
        || (invocation.Type is INamedTypeSymbol { TypeArguments.Length: 1 } taskType
            && BfiSymbolCache.IsOriginal(taskType.TypeArguments[0], symbols.NpgsqlConnection));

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

            if (node is BlockSyntax block && HasEarlierConnection(block, openCall, innerReceiver, model, symbols))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasEarlierConnection(
        BlockSyntax block,
        SyntaxNode openCall,
        ISymbol? innerReceiver,
        SemanticModel model,
        BfiSymbolCache symbols)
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
