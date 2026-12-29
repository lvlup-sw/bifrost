// =============================================================================
// <copyright file="ZeroArrowClosureGuard.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The hot-path closure guard of <see cref="ZeroArrowControlFlowRule"/>, check (e). In a hot-path project it
/// reports each non-static lambda, anonymous method, query clause and local function that uses a local, a parameter
/// or a range variable of an enclosing callable, because each use costs a closure object and a delegate on a path
/// that must not allocate. <see cref="ZeroArrowWalker"/> calls it for each closure that it meets. It reads the
/// operation tree of the closure, where a captured variable is a local or parameter reference whose owner is not
/// the closure or a callable inside it.
/// </summary>
internal static class ZeroArrowClosureGuard
{
    private const string Fix = "a static lambda with an explicit state argument, or a synchronous private static helper that takes its inputs as parameters,";

    /// <summary>Checks one lambda, anonymous method, local function or query expression.</summary>
    /// <param name="context">The context of the callable root that holds the closure.</param>
    /// <param name="closure">The syntax of the closure.</param>
    /// <param name="reporter">The reporter.</param>
    public static void Check(SyntaxNodeAnalysisContext context, SyntaxNode closure, RuleReporter reporter)
    {
        var model = context.SemanticModel;
        var operation = model.GetOperation(closure, context.CancellationToken);
        if (operation is null)
        {
            return;
        }

        var member = Member(model.GetEnclosingSymbol(closure.SpanStart, context.CancellationToken));
        switch (operation is IDelegateCreationOperation creation ? creation.Target : operation)
        {
            case IAnonymousFunctionOperation lambda:
                Function(context, lambda, lambda.Symbol, member, reporter);
                return;
            case ILocalFunctionOperation function:
                Function(context, function, function.Symbol, member, reporter);
                return;
            case ITranslatedQueryOperation query:
                Clauses(context, query, member, reporter);
                return;
        }
    }

    private static ISymbol? Member(ISymbol? enclosing)
    {
        var member = enclosing;
        while (member is IMethodSymbol { MethodKind: MethodKind.AnonymousFunction or MethodKind.LocalFunction })
        {
            member = member.ContainingSymbol;
        }

        return member;
    }

    /// <summary>
    /// Checks the lambdas that the compiler makes for the clauses of a query. A lambda that the source writes and a
    /// nested query are left to the walker, which meets them itself.
    /// </summary>
    private static void Clauses(SyntaxNodeAnalysisContext context, IOperation operation, ISymbol? member, RuleReporter reporter)
    {
        foreach (var child in operation.ChildOperations)
        {
            if (child is ITranslatedQueryOperation || child.Syntax is AnonymousFunctionExpressionSyntax)
            {
                continue;
            }

            if (child is IAnonymousFunctionOperation clause)
            {
                Function(context, clause, clause.Symbol, member, reporter);
            }

            Clauses(context, child, member, reporter);
        }
    }

    private static void Function(SyntaxNodeAnalysisContext context, IOperation operation, IMethodSymbol closure, ISymbol? member, RuleReporter reporter)
    {
        if (closure.IsStatic || FirstCapture(operation, closure, member) is not { } captured)
        {
            return;
        }

        var anchor = Anchor(operation.Syntax);
        reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.ZeroArrowControlFlow,
            anchor.GetLocation(),
            Shape(operation, closure) + " that captures '" + captured.Name + "' on a hot path",
            ZeroArrowControlFlowRule.Place(anchor.Parent ?? operation.Syntax),
            Fix);
    }

    private static string Shape(IOperation operation, IMethodSymbol closure)
    {
        if (operation is ILocalFunctionOperation)
        {
            return "local function " + closure.Name;
        }

        return operation.Syntax is AnonymousFunctionExpressionSyntax ? "lambda" : "query clause";
    }

    private static SyntaxToken Anchor(SyntaxNode syntax) =>
        syntax switch
        {
            LambdaExpressionSyntax lambda => lambda.ArrowToken,
            LocalFunctionStatementSyntax function => function.Identifier,
            _ => syntax.GetFirstToken(),
        };

    private static ISymbol? FirstCapture(IOperation operation, IMethodSymbol closure, ISymbol? member)
    {
        if (operation is INameOfOperation)
        {
            return null;
        }

        var variable = Variable(operation, member);
        if (variable is not null && !IsDeclaredIn(variable.ContainingSymbol, closure))
        {
            return variable;
        }

        foreach (var child in operation.ChildOperations)
        {
            if (FirstCapture(child, closure, member) is { } captured)
            {
                return captured;
            }
        }

        return null;
    }

    /// <summary>
    /// Gets the local, parameter or range variable that an operation uses. A constant local is a value and not a
    /// variable. A method can read primary constructor state through the instance. Initializers still
    /// run in the constructor and a lambda there can close over a parameter.
    /// </summary>
    private static ISymbol? Variable(IOperation operation, ISymbol? member) =>
        operation switch
        {
            ILocalReferenceOperation { Local.IsConst: false } local => local.Local,
            IParameterReferenceOperation { Parameter: var parameter } when !IsInstanceState(parameter, member) => parameter,
            _ => null,
        };

    private static bool IsInstanceState(IParameterSymbol parameter, ISymbol? member) =>
        parameter.ContainingSymbol is IMethodSymbol { MethodKind: MethodKind.Constructor } constructor
        && member is IMethodSymbol { IsStatic: false, MethodKind: not MethodKind.Constructor }
        && SymbolEqualityComparer.Default.Equals(constructor.ContainingType, member.ContainingType);

    private static bool IsDeclaredIn(ISymbol? owner, IMethodSymbol closure)
    {
        for (var current = owner; current is IMethodSymbol { MethodKind: MethodKind.AnonymousFunction or MethodKind.LocalFunction }; current = current.ContainingSymbol)
        {
            if (SymbolEqualityComparer.Default.Equals(current, closure))
            {
                return true;
            }
        }

        return false;
    }
}
