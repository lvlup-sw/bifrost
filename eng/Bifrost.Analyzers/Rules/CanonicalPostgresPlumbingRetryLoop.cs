// =============================================================================
// <copyright file="CanonicalPostgresPlumbingRetryLoop.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Finds the retry loop of BFI020: a <c>for</c>, <c>foreach</c>, <c>while</c> or <c>do</c> statement whose body holds a
/// <c>try</c> with a catch clause that discriminates a Postgres fault and lets the loop run again.
/// </summary>
/// <remarks>
/// <para>
/// A catch clause discriminates a Postgres fault when it declares <c>DbException</c> or a type derived from it
/// (<c>NpgsqlException</c>, <c>PostgresException</c>), or when it declares a base of those, or nothing, and its filter
/// or its block tests for such a type or reads a member of one, such as <c>SqlState</c> or <c>IsTransient</c>. A call
/// in the filter or the block that takes the exception also counts when it calls a classifier: a method of a declared
/// retry owner, such as <c>PostgresTransientRetry.IsTransientFault</c>, or a method of the same compilation whose own
/// body tests for a Postgres fault. Follow calls that forward the exception, visiting each method once so mutually
/// recursive predicates and calls to a shared classifier cannot hide a retry or exhaust the stack.
/// </para>
/// <para>
/// The clause lets the loop run again when the end of its block is reachable, or when it leaves the block with
/// <c>continue</c> or <c>goto</c>, or with a <c>break</c> that only leaves a <c>switch</c> between the <c>try</c> and
/// the loop. A clause that always returns, throws or breaks out of the loop is not a retry. The search for the loop
/// stops at a lambda, a local function and a member, so the rule never joins a catch to a loop of another callable.
/// </para>
/// <para>
/// A filter must call a declared retry gate, alone or as an operand of <c>&amp;&amp;</c>. If the try block commits
/// a scoped transaction, the gate must receive that transaction, including through a direct copy into a nullable
/// local. Omitting the optional argument would let a lost commit acknowledgement retry the whole transaction.
/// <c>FencedCommit.CommitOnce</c> and <c>CommitOnceAsync</c> commit a raw transaction and record nothing for the
/// gate, so no gate covers a try block that calls one of them.
/// </para>
/// </remarks>
internal sealed class CanonicalPostgresPlumbingRetryLoop
{
    private readonly CanonicalPostgresPlumbingSymbols symbols;
    private readonly HashSet<string> gates;
    private readonly HashSet<string> owners;

    /// <summary>The fault that the body of a method of this compilation tests for; the empty text when it tests for none.</summary>
    private readonly ConcurrentDictionary<IMethodSymbol, string> classifiers = new(SymbolEqualityComparer.Default);

    /// <summary>Initializes a new instance of the <see cref="CanonicalPostgresPlumbingRetryLoop"/> class.</summary>
    /// <param name="symbols">The resolved declarations.</param>
    /// <param name="gates">The declared retry gates, each <c>Namespace.Type.Method</c>.</param>
    /// <param name="owners">The declared retry owners, whose methods classify a Postgres fault.</param>
    public CanonicalPostgresPlumbingRetryLoop(CanonicalPostgresPlumbingSymbols symbols, HashSet<string> gates, HashSet<string> owners)
    {
        this.symbols = symbols;
        this.gates = gates;
        this.owners = owners;
    }

    /// <summary>Names the Postgres fault that a catch clause retries in a loop.</summary>
    /// <param name="clause">The catch clause.</param>
    /// <param name="model">The semantic model of its tree.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The fault, or <see langword="null"/> when the clause is not an ungated retry of a Postgres fault.</returns>
    public string? RetriedFault(CatchClauseSyntax clause, SemanticModel model, CancellationToken cancellationToken)
    {
        if (clause.Parent is not TryStatementSyntax attempt
            || !IsInLoop(attempt, out var breakLeavesLoop)
            || this.IsGated(attempt, clause.Filter, model, cancellationToken))
        {
            return null;
        }

        var fault = this.FaultOf(clause, model, cancellationToken);
        return fault is not null && RunsAgain(clause.Block, model, breakLeavesLoop) ? fault : null;
    }

    private static bool IsInLoop(TryStatementSyntax attempt, out bool breakLeavesLoop)
    {
        breakLeavesLoop = true;
        for (var node = attempt.Parent; node is not null; node = node.Parent)
        {
            if (node is MemberDeclarationSyntax or AccessorDeclarationSyntax or AnonymousFunctionExpressionSyntax or LocalFunctionStatementSyntax)
            {
                return false;
            }

            if (node is ForStatementSyntax or CommonForEachStatementSyntax or WhileStatementSyntax or DoStatementSyntax)
            {
                return true;
            }

            breakLeavesLoop &= node is not SwitchStatementSyntax;
        }

        return false;
    }

    private static BlockSyntax? BlockOf(SyntaxNode declaration) => declaration switch
    {
        BaseMethodDeclarationSyntax method => method.Body,
        LocalFunctionStatementSyntax function => function.Body,
        _ => null,
    };

    private static ArrowExpressionClauseSyntax? ArrowOf(SyntaxNode declaration) => declaration switch
    {
        BaseMethodDeclarationSyntax method => method.ExpressionBody,
        LocalFunctionStatementSyntax function => function.ExpressionBody,
        _ => null,
    };

    private string? FaultOf(CatchClauseSyntax clause, SemanticModel model, CancellationToken cancellationToken)
    {
        var declared = clause.Declaration is { } declaration ? model.GetTypeInfo(declaration.Type, cancellationToken).Type : null;
        if (CanonicalPostgresPlumbingSymbols.IsOrDerivesFrom(declared, this.symbols.Faults))
        {
            return Display(declared);
        }

        if (declared is not null && !this.symbols.IsBaseOfFault(declared))
        {
            return null;
        }

        return this.FaultIn(clause.Filter?.FilterExpression, model, pending: null, cancellationToken)
            ?? this.FaultIn(clause.Block, model, pending: null, cancellationToken);
    }

    private string? FaultIn(SyntaxNode? node, SemanticModel model, Queue<IMethodSymbol>? pending, CancellationToken cancellationToken)
    {
        var root = node is null ? null : model.GetOperation(node, cancellationToken);
        if (root is null)
        {
            return null;
        }

        foreach (var operation in root.DescendantsAndSelf())
        {
            var fault = this.FaultOf(operation, model, pending, cancellationToken);
            if (fault is not null)
            {
                return fault;
            }
        }

        return null;
    }

    private string? FaultOf(IOperation operation, SemanticModel model, Queue<IMethodSymbol>? pending, CancellationToken cancellationToken)
    {
        var tested = TestedType(operation);
        if (CanonicalPostgresPlumbingSymbols.IsOrDerivesFrom(tested, this.symbols.Faults))
        {
            return Display(tested);
        }

        if (operation is not IInvocationOperation call || !this.TakesAFault(call))
        {
            return null;
        }

        var method = call.TargetMethod.OriginalDefinition;
        if (pending is null)
        {
            return this.ClassifiedFault(method, model, cancellationToken);
        }

        pending.Enqueue(method);
        return null;
    }

    /// <summary>Tells whether a call takes an exception that can be a Postgres fault: a caught <c>Exception</c>, not an <c>object</c>.</summary>
    private bool TakesAFault(IInvocationOperation call)
    {
        foreach (var argument in call.Arguments)
        {
            var type = RoslynUnwrap.ImplicitConversions(argument.Value)?.Type;
            if (type is { SpecialType: not SpecialType.System_Object } && this.symbols.IsBaseOfFault(type))
            {
                return true;
            }
        }

        return false;
    }

    private string? ClassifiedFault(IMethodSymbol method, SemanticModel model, CancellationToken cancellationToken)
    {
        if (!this.classifiers.TryGetValue(method, out var known))
        {
            known = this.classifiers.GetOrAdd(method, this.FindFault(method, model, cancellationToken));
        }

        return known.Length == 0 ? null : known;
    }

    private string FindFault(IMethodSymbol root, SemanticModel model, CancellationToken cancellationToken)
    {
        var pending = new Queue<IMethodSymbol>();
        var visited = new HashSet<IMethodSymbol>(SymbolEqualityComparer.Default);
        pending.Enqueue(root);
        while (pending.Count != 0)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var method = pending.Dequeue();
            if (!visited.Add(method))
            {
                continue;
            }

            if (this.owners.Count != 0 && method.ContainingType is { } owner && this.owners.Contains(TypeNames.FullName(owner)))
            {
                return TypeNames.FullName(owner) + "." + method.Name;
            }

            var found = this.BodyFault(method, model, pending, cancellationToken);
            if (found.Length != 0)
            {
                return found;
            }
        }

        return string.Empty;
    }

    private string BodyFault(IMethodSymbol method, SemanticModel model, Queue<IMethodSymbol> pending, CancellationToken cancellationToken)
    {
        if (!SymbolEqualityComparer.Default.Equals(method.ContainingAssembly, model.Compilation.Assembly)
            || !RoslynSymbols.TryGetFirstSyntax<SyntaxNode>(method, cancellationToken, out var declaration))
        {
            return string.Empty;
        }

        SyntaxNode? body = BlockOf(declaration);
        body ??= ArrowOf(declaration)?.Expression;
        if (body is null)
        {
            return string.Empty;
        }

        var bodyModel = declaration.SyntaxTree == model.SyntaxTree ? model : model.Compilation.GetSemanticModel(declaration.SyntaxTree);
        return this.FaultIn(body, bodyModel, pending, cancellationToken) ?? string.Empty;
    }

    private static ITypeSymbol? TestedType(IOperation operation) => operation switch
    {
        IIsTypeOperation test => test.TypeOperand,
        IDeclarationPatternOperation pattern => pattern.MatchedType,
        ITypePatternOperation pattern => pattern.MatchedType,
        IRecursivePatternOperation pattern => pattern.MatchedType,
        IConversionOperation { IsImplicit: false } conversion => conversion.Type,
        IMemberReferenceOperation member => member.Member.ContainingType,
        IInvocationOperation { Instance: not null } call => call.TargetMethod.ContainingType,
        _ => null,
    };

    private bool IsGated(TryStatementSyntax attempt, CatchFilterClauseSyntax? filter, SemanticModel model, CancellationToken cancellationToken) =>
        filter is not null && this.gates.Count != 0
        && this.IsGate(model.GetOperation(filter.FilterExpression, cancellationToken), model.GetOperation(attempt.Block, cancellationToken));

    private bool IsGate(IOperation? wrapped, IOperation? body)
    {
        var condition = RoslynUnwrap.ImplicitConversions(wrapped);
        if (condition is IBinaryOperation { OperatorKind: BinaryOperatorKind.ConditionalAnd } both)
        {
            return this.IsGate(both.LeftOperand, body) || this.IsGate(both.RightOperand, body);
        }

        return condition is IInvocationOperation { TargetMethod: { ContainingType: { } owner } method } gate
            && this.gates.Contains(TypeNames.FullName(owner) + "." + method.Name)
            && body is not null && this.GuardsCommits(body, gate);
    }

    /// <summary>
    /// The dispatcher opens the transaction inside the try and copies it to an outer local before committing.
    /// Only a direct assignment in the attempted block establishes that copy. Other callables own their commits.
    /// </summary>
    private bool GuardsCommits(IOperation body, IInvocationOperation gate)
    {
        var guarded = ArgumentSymbol(gate, 1);
        ISymbol? copiedFrom = null;
        foreach (var operation in body.Descendants())
        {
            if (operation is not (ISimpleAssignmentOperation or IArgumentOperation or IInvocationOperation)
                || LocalValues.IsDeferred(operation.Syntax, body.Syntax))
            {
                continue;
            }

            if (operation is ISimpleAssignmentOperation assignment && guarded is not null
                && SymbolEqualityComparer.Default.Equals(guarded, LocalOrParameter(assignment.Target)))
            {
                copiedFrom = ReferenceEquals(assignment.Parent?.Parent, body) ? LocalOrParameter(assignment.Value) : null;
                continue;
            }

            if (copiedFrom is not null && InvalidatesCopy(operation, guarded, copiedFrom))
            {
                copiedFrom = null;
            }

            if (operation is IInvocationOperation call && this.IsFencedCommit(call)
                && (IsUnrecordedCommit(call) || !MatchesCommit(ArgumentSymbol(call, 0), guarded, copiedFrom)))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>A single-shot commit leaves the retry state open, so the gate would replay a commit whose outcome is unknown.</summary>
    private static bool IsUnrecordedCommit(IInvocationOperation call) =>
        call.TargetMethod.Name is "CommitOnce" or "CommitOnceAsync";

    private static bool InvalidatesCopy(IOperation operation, ISymbol? guarded, ISymbol copy) =>
        operation switch
        {
            ISimpleAssignmentOperation assignment => SymbolEqualityComparer.Default.Equals(LocalOrParameter(assignment.Target), copy),
            IArgumentOperation { Parameter.RefKind: RefKind.Ref or RefKind.Out } argument =>
                MatchesCommit(LocalOrParameter(argument.Value), guarded, copy),
            _ => false,
        };

    private bool IsFencedCommit(IInvocationOperation call) =>
        call.TargetMethod is
        {
            Name: "CommitAsync" or "TryCommitAsync" or "CommitOnce" or "CommitOnceAsync",
            ContainingType: { Name: "FencedCommit" } owner,
        }
        && this.owners.Contains(TypeNames.FullName(owner));

    private static bool MatchesCommit(ISymbol? committed, ISymbol? guarded, ISymbol? copiedFrom) =>
        committed is not null && (SymbolEqualityComparer.Default.Equals(committed, guarded)
            || SymbolEqualityComparer.Default.Equals(committed, copiedFrom));

    private static ISymbol? ArgumentSymbol(IInvocationOperation call, int ordinal)
    {
        foreach (var argument in call.Arguments)
        {
            if (argument.ArgumentKind == ArgumentKind.Explicit && argument.Parameter?.Ordinal == ordinal)
            {
                return LocalOrParameter(argument.Value);
            }
        }

        return null;
    }

    private static ISymbol? LocalOrParameter(IOperation value) => RoslynUnwrap.AllConversions(value) switch
    {
        ILocalReferenceOperation local => local.Local,
        IParameterReferenceOperation parameter => parameter.Parameter,
        _ => null,
    };

    private static bool RunsAgain(BlockSyntax block, SemanticModel model, bool breakLeavesLoop)
    {
        var flow = model.AnalyzeControlFlow(block);
        if (flow is null || !flow.Succeeded || flow.EndPointIsReachable)
        {
            return true;
        }

        foreach (var exit in flow.ExitPoints)
        {
            if (!Leaves(exit, breakLeavesLoop))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Tells whether a jump out of the catch block ends the loop. A <c>return</c> and a <c>yield break</c> end the
    /// method, and a <c>break</c> ends the loop unless a <c>switch</c> between the two takes it. A <c>continue</c>
    /// and a <c>goto</c> do not: the first runs the loop again, and the rule does not follow the second.
    /// </summary>
    private static bool Leaves(SyntaxNode exit, bool breakLeavesLoop) =>
        exit.IsKind(SyntaxKind.ReturnStatement)
        || exit.IsKind(SyntaxKind.YieldBreakStatement)
        || (breakLeavesLoop && exit.IsKind(SyntaxKind.BreakStatement));

    private static string Display(ITypeSymbol? type) =>
        type is INamedTypeSymbol named ? TypeNames.FullName(named) : type?.Name ?? "DbException";
}
