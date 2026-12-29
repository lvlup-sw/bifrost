// =============================================================================
// <copyright file="BitsetAndGraphWalkRule.Bitset.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Threading;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <content>Clause A of BFI024: the open-coded bit-scan loop.</content>
internal static partial class BitsetAndGraphWalkRule
{
    private static bool CheckBitScan(SyntaxNodeAnalysisContext context, InvocationExpressionSyntax scan, BitsetAndGraphWalkScope walks)
    {
        if (scan.ArgumentList.Arguments.Count != 1 || EnclosingLoop(scan) is not { } innermost)
        {
            return false;
        }

        var model = context.SemanticModel;
        var cancellation = context.CancellationToken;
        if (model.GetSymbolInfo(scan, cancellation).Symbol is not IMethodSymbol method || !walks.IsBitScan(method))
        {
            return false;
        }

        if (TypeNames.EnclosingIn(context.ContainingSymbol, walks.BitsetOwners) is not null)
        {
            return false;
        }

        var argument = scan.ArgumentList.Arguments[0].Expression;
        for (var loop = innermost; loop is not null; loop = EnclosingLoop(loop))
        {
            if (!TryFindClearedMask(argument, loop, model, cancellation, out var mask))
            {
                continue;
            }

            return !IsCompareAndSwapLoop(loop, mask, walks) && ReportBitScan(context, scan, method, loop, mask, walks);
        }

        return false;
    }

    private static bool ReportBitScan(
        SyntaxNodeAnalysisContext context,
        InvocationExpressionSyntax scan,
        IMethodSymbol method,
        StatementSyntax loop,
        ScannedMask mask,
        BitsetAndGraphWalkScope walks)
    {
        walks.Reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.BitsetAndGraphWalk,
            scan.GetLocation(),
            method.ContainingType.Name + "." + method.Name + "(" + mask.Text + ") with a bit clear of " + mask.Text + " in a " + LoopWord(loop) + " loop",
            Place(context.ContainingSymbol),
            walks.BitsetEntryPoint);
        return true;
    }

    /// <summary>
    /// Finds a variable that the scanned argument reads, that the loop carries from one pass to the next, and that
    /// the loop clears a bit of.
    /// </summary>
    private static bool TryFindClearedMask(
        ExpressionSyntax argument,
        StatementSyntax loop,
        SemanticModel model,
        CancellationToken cancellation,
        out ScannedMask mask)
    {
        foreach (var node in argument.DescendantNodesAndSelf(InLoop))
        {
            if (TryReadMask(node, model, cancellation, out mask) && mask.IsCarriedBy(loop) && ClearsBit(loop, mask))
            {
                return true;
            }
        }

        mask = default;
        return false;
    }

    private static bool TryReadMask(SyntaxNode node, SemanticModel model, CancellationToken cancellation, out ScannedMask mask)
    {
        mask = default;
        if (node is ElementAccessExpressionSyntax element)
        {
            mask = new ScannedMask(element, null, model, cancellation);
            return true;
        }

        if (node is not (IdentifierNameSyntax or MemberAccessExpressionSyntax)
            || (node.Parent is MemberAccessExpressionSyntax access && node == access.Name))
        {
            return false;
        }

        var symbol = model.GetSymbolInfo(node, cancellation).Symbol;
        if (symbol is not (ILocalSymbol or IParameterSymbol or IFieldSymbol or IPropertySymbol))
        {
            return false;
        }

        mask = new ScannedMask((ExpressionSyntax)node, symbol, model, cancellation);
        return true;
    }

    private static bool InLoop(SyntaxNode node) =>
        node is not (AnonymousFunctionExpressionSyntax or LocalFunctionStatementSyntax);

    private static bool ClearsBit(StatementSyntax loop, ScannedMask mask)
    {
        foreach (var node in loop.DescendantNodes(InLoop))
        {
            if (node is AssignmentExpressionSyntax assignment && IsBitClear(assignment, loop, mask))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsBitClear(AssignmentExpressionSyntax assignment, StatementSyntax loop, ScannedMask mask)
    {
        if (!mask.Is(assignment.Left))
        {
            return false;
        }

        return assignment.Kind() switch
        {
            SyntaxKind.AndAssignmentExpression or SyntaxKind.ExclusiveOrAssignmentExpression => true,
            SyntaxKind.SubtractAssignmentExpression => IsIsolatedBit(assignment.Right, loop, mask, followAlias: true),
            SyntaxKind.SimpleAssignmentExpression => IsClearedValue(assignment.Right, loop, mask, followAlias: true),
            _ => false,
        };
    }

    /// <summary>Tells whether a value is the scanned variable with a bit removed.</summary>
    private static bool IsClearedValue(ExpressionSyntax value, StatementSyntax loop, ScannedMask mask, bool followAlias) =>
        RoslynUnwrap.TransparentSyntax(value) switch
        {
            BinaryExpressionSyntax binary when binary.IsKind(SyntaxKind.BitwiseAndExpression) || binary.IsKind(SyntaxKind.ExclusiveOrExpression)
                => mask.IsIn(binary),
            BinaryExpressionSyntax binary when binary.IsKind(SyntaxKind.SubtractExpression)
                => mask.Is(binary.Left) && IsIsolatedBit(binary.Right, loop, mask, followAlias: true),
            InvocationExpressionSyntax call => SimpleName(call.Expression) == "ResetLowestSetBit" && mask.IsIn(call.ArgumentList),
            IdentifierNameSyntax alias when followAlias
                => AliasValue(alias, loop, mask) is { } initial && IsClearedValue(initial, loop, mask, followAlias: false),
            _ => false,
        };

    /// <summary>Tells whether a value is one bit: a shift, or an <c>&amp;</c> over the scanned variable such as <c>x &amp; -x</c>.</summary>
    private static bool IsIsolatedBit(ExpressionSyntax value, StatementSyntax loop, ScannedMask mask, bool followAlias) =>
        RoslynUnwrap.TransparentSyntax(value) switch
        {
            BinaryExpressionSyntax binary when binary.IsKind(SyntaxKind.LeftShiftExpression) => true,
            BinaryExpressionSyntax binary when binary.IsKind(SyntaxKind.BitwiseAndExpression) => mask.IsIn(binary),
            IdentifierNameSyntax alias when followAlias
                => AliasValue(alias, loop, mask) is { } initial && IsIsolatedBit(initial, loop, mask, followAlias: false),
            _ => false,
        };

    /// <summary>Reads the initial value of a local that the loop declares, so one named step does not hide a bit clear.</summary>
    private static ExpressionSyntax? AliasValue(IdentifierNameSyntax alias, StatementSyntax loop, ScannedMask mask)
    {
        if (mask.Model.GetSymbolInfo(alias, mask.Cancellation).Symbol is not ILocalSymbol local)
        {
            return null;
        }

        if (!RoslynSymbols.TryGetFirstSyntax<VariableDeclaratorSyntax>(local, mask.Cancellation, out var declarator) || !loop.Span.Contains(declarator.Span))
        {
            return null;
        }

        return declarator.Initializer?.Value;
    }

    /// <summary>
    /// Tells whether the loop is an atomic compare-and-swap loop over the scanned variable: it calls
    /// <c>Interlocked.CompareExchange</c> with an argument that reads the variable.
    /// </summary>
    private static bool IsCompareAndSwapLoop(StatementSyntax loop, ScannedMask mask, BitsetAndGraphWalkScope walks)
    {
        foreach (var node in loop.DescendantNodes(InLoop))
        {
            if (node is InvocationExpressionSyntax call && IsCompareExchangeOn(call, mask, walks))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsCompareExchangeOn(InvocationExpressionSyntax call, ScannedMask mask, BitsetAndGraphWalkScope walks) =>
        SimpleName(call.Expression) == "CompareExchange"
        && mask.IsIn(call.ArgumentList)
        && mask.Model.GetSymbolInfo(call, mask.Cancellation).Symbol is IMethodSymbol method
        && walks.IsCompareExchange(method);

    private static StatementSyntax? LoopBody(StatementSyntax loop) => loop switch
    {
        WhileStatementSyntax whileLoop => whileLoop.Statement,
        DoStatementSyntax doLoop => doLoop.Statement,
        ForStatementSyntax forLoop => forLoop.Statement,
        CommonForEachStatementSyntax forEachLoop => forEachLoop.Statement,
        _ => null,
    };

    private static string LoopWord(StatementSyntax loop) => loop switch
    {
        WhileStatementSyntax => "while",
        DoStatementSyntax => "do",
        ForStatementSyntax => "for",
        _ => "foreach",
    };

    /// <summary>
    /// The variable that a bit scan reads: its expression, and its symbol when it is a local, a parameter, a field
    /// or a property. An array element must have the same syntax and stable indices in the loop.
    /// </summary>
    private readonly struct ScannedMask
    {
        private readonly ExpressionSyntax expression;
        private readonly ISymbol? symbol;

        public ScannedMask(ExpressionSyntax expression, ISymbol? symbol, SemanticModel model, CancellationToken cancellation)
        {
            this.expression = expression;
            this.symbol = symbol;
            this.Model = model;
            this.Cancellation = cancellation;
        }

        public SemanticModel Model { get; }

        public CancellationToken Cancellation { get; }

        public string Text => this.expression.ToString();

        /// <summary>
        /// Tells whether the loop keeps the variable from one pass to the next. A local that the loop body declares
        /// starts anew in each pass, so a scan and a clear of it are one step and not an iteration.
        /// </summary>
        public bool IsCarriedBy(StatementSyntax loop)
        {
            if (this.expression is ElementAccessExpressionSyntax element)
            {
                return this.HasStableIndices(element, loop);
            }

            if (this.symbol is not ILocalSymbol local || LoopBody(loop) is not { } body)
            {
                return true;
            }

            return !RoslynSymbols.TryGetFirstSyntax<SyntaxNode>(local, this.Cancellation, out var declaration)
                || !body.Span.Contains(declaration.Span);
        }

        /// <summary>Tells whether an expression is the variable, under parentheses, casts and <c>checked</c>.</summary>
        public bool Is(ExpressionSyntax? candidate)
        {
            var inner = RoslynUnwrap.TransparentSyntax(candidate);
            if (inner is null)
            {
                return false;
            }

            if (this.symbol is null)
            {
                return SyntaxFactory.AreEquivalent(inner, this.expression);
            }

            return SimpleName(inner) == this.symbol.Name
                && SymbolEqualityComparer.Default.Equals(this.Model.GetSymbolInfo(inner, this.Cancellation).Symbol, this.symbol)
                && (this.symbol is not (IFieldSymbol or IPropertySymbol)
                    || (this.Model.GetOperation(this.expression, this.Cancellation) is { } read
                        && StorageIdentity.Matches(read, this.Model.GetOperation(inner, this.Cancellation))));
        }

        private bool HasStableIndices(ElementAccessExpressionSyntax element, StatementSyntax loop)
        {
            var flow = this.Model.AnalyzeDataFlow(loop);
            foreach (var argument in element.ArgumentList.Arguments)
            {
                var index = argument.Expression;
                if (this.Model.GetConstantValue(index, this.Cancellation).HasValue)
                {
                    continue;
                }

                var symbol = this.Model.GetSymbolInfo(index, this.Cancellation).Symbol;
                if (symbol is not (ILocalSymbol or IParameterSymbol) || flow is not { Succeeded: true }
                    || flow.WrittenInside.Contains(symbol, SymbolEqualityComparer.Default))
                {
                    return false;
                }
            }

            return true;
        }

        /// <summary>Tells whether a syntax tree reads the variable anywhere.</summary>
        public bool IsIn(SyntaxNode tree)
        {
            foreach (var node in tree.DescendantNodesAndSelf(InLoop))
            {
                if (node is ExpressionSyntax candidate && this.Is(candidate))
                {
                    return true;
                }
            }

            return false;
        }
    }
}
