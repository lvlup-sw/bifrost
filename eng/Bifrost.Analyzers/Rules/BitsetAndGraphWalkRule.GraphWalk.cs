// =============================================================================
// <copyright file="BitsetAndGraphWalkRule.GraphWalk.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Threading;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <content>Clauses B and C of BFI024: the worklist walk and the recursive walk over a model type.</content>
internal static partial class BitsetAndGraphWalkRule
{
    /// <summary>What a call by its name can do to a set or a dictionary.</summary>
    private enum MembershipRole
    {
        /// <summary>The name does nothing to a membership.</summary>
        None,

        /// <summary><c>Add</c>: it tests and marks a set, and writes a dictionary.</summary>
        Add,

        /// <summary><c>UnionWith</c>: it marks a set.</summary>
        Union,

        /// <summary><c>TryAdd</c>, <c>GetOrAdd</c> or <c>AddOrUpdate</c>: it tests and writes a dictionary.</summary>
        TestAndWrite,

        /// <summary><c>SetItem</c>: it writes a dictionary.</summary>
        Write,

        /// <summary><c>ContainsKey</c> or <c>TryGetValue</c>: it tests a dictionary.</summary>
        Test,
    }

    private static bool CheckRemoval(SyntaxNodeAnalysisContext context, InvocationExpressionSyntax removal, BitsetAndGraphWalkScope walks)
    {
        if (context.SemanticModel.GetSymbolInfo(removal, context.CancellationToken).Symbol is not IMethodSymbol method
            || !walks.IsQueueOrStack(method.ContainingType))
        {
            return false;
        }

        return ReportWalk(context, removal, method.ContainingType, walks);
    }

    private static bool CheckListPop(SyntaxNodeAnalysisContext context, InvocationExpressionSyntax removal, BitsetAndGraphWalkScope walks)
    {
        if (!IsEndRemoval(removal))
        {
            return false;
        }

        if (context.SemanticModel.GetSymbolInfo(removal, context.CancellationToken).Symbol is not IMethodSymbol method
            || !walks.IsList(method.ContainingType))
        {
            return false;
        }

        return ReportWalk(context, removal, method.ContainingType, walks);
    }

    private static bool CheckListAppend(SyntaxNodeAnalysisContext context, InvocationExpressionSyntax append, BitsetAndGraphWalkScope walks)
    {
        if (Receiver(append) is not { } list || CursorLoop(append, list) is not { } loop)
        {
            return false;
        }

        if (!IsFirstAppend(loop, append, list) || HasEndRemoval(loop, list))
        {
            return false;
        }

        if (context.SemanticModel.GetSymbolInfo(append, context.CancellationToken).Symbol is not IMethodSymbol method
            || !walks.IsList(method.ContainingType))
        {
            return false;
        }

        return ReportWalk(context, append, method.ContainingType, walks);
    }

    /// <summary>Tells whether a <c>RemoveAt</c> takes the first or the last item, which is how a list serves as a queue or a stack.</summary>
    private static bool IsEndRemoval(InvocationExpressionSyntax removal)
    {
        if (removal.ArgumentList.Arguments.Count != 1 || Receiver(removal) is not { } list)
        {
            return false;
        }

        var index = RoslynUnwrap.TransparentSyntax(removal.ArgumentList.Arguments[0].Expression);
        if (index is LiteralExpressionSyntax { Token.ValueText: "0" })
        {
            return true;
        }

        return index is BinaryExpressionSyntax { Right: LiteralExpressionSyntax { Token.ValueText: "1" } } last
            && last.IsKind(SyntaxKind.SubtractExpression)
            && IsCountOf(last.Left, list);
    }

    private static bool IsCountOf(SyntaxNode? node, ExpressionSyntax list) =>
        RoslynUnwrap.TransparentSyntax(node as ExpressionSyntax) is MemberAccessExpressionSyntax { Name.Identifier.ValueText: "Count" } count
        && SyntaxFactory.AreEquivalent(count.Expression, list);

    /// <summary>
    /// Finds the loop that uses a list as a growing worklist: a <c>for</c>, <c>while</c> or <c>do</c> loop around the
    /// append whose condition reads the <c>Count</c> of the same list, so each appended item is visited later.
    /// </summary>
    private static StatementSyntax? CursorLoop(InvocationExpressionSyntax append, ExpressionSyntax list)
    {
        for (var loop = EnclosingLoop(append); loop is not null; loop = EnclosingLoop(loop))
        {
            if (LoopCondition(loop) is { } condition && !condition.Span.Contains(append.Span) && ReadsCountOf(condition, list))
            {
                return loop;
            }
        }

        return null;
    }

    private static ExpressionSyntax? LoopCondition(StatementSyntax loop) => loop switch
    {
        WhileStatementSyntax whileLoop => whileLoop.Condition,
        DoStatementSyntax doLoop => doLoop.Condition,
        ForStatementSyntax forLoop => forLoop.Condition,
        _ => null,
    };

    private static bool ReadsCountOf(ExpressionSyntax condition, ExpressionSyntax list)
    {
        foreach (var node in condition.DescendantNodesAndSelf())
        {
            if (IsCountOf(node, list))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Tells whether an append is the first one to the list in the loop, so one loop gives one diagnostic.</summary>
    private static bool IsFirstAppend(StatementSyntax loop, InvocationExpressionSyntax append, ExpressionSyntax list)
    {
        foreach (var node in loop.DescendantNodes())
        {
            if (node is InvocationExpressionSyntax candidate && IsAppendTo(candidate, list))
            {
                return candidate.SpanStart == append.SpanStart;
            }
        }

        return false;
    }

    /// <summary>Tells whether the loop also pops the list, in which case the removal reports the walk and the append stays silent.</summary>
    private static bool HasEndRemoval(StatementSyntax loop, ExpressionSyntax list)
    {
        foreach (var node in loop.DescendantNodes())
        {
            if (node is InvocationExpressionSyntax candidate && IsEndRemovalFrom(candidate, list))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsEndRemovalFrom(InvocationExpressionSyntax candidate, ExpressionSyntax list) =>
        SimpleName(candidate.Expression) == "RemoveAt"
        && IsEndRemoval(candidate)
        && Receiver(candidate) is { } receiver
        && SyntaxFactory.AreEquivalent(receiver, list);

    private static bool IsAppendTo(InvocationExpressionSyntax candidate, ExpressionSyntax list) =>
        SimpleName(candidate.Expression) is "Add" or "AddRange"
        && Receiver(candidate) is { } receiver
        && SyntaxFactory.AreEquivalent(receiver, list);

    private static bool ReportWalk(
        SyntaxNodeAnalysisContext context,
        InvocationExpressionSyntax trigger,
        INamedTypeSymbol worklist,
        BitsetAndGraphWalkScope walks)
    {
        if (TypeNames.EnclosingIn(context.ContainingSymbol, walks.GraphWalkOwners) is not null)
        {
            return false;
        }

        if (!TryFindCallableWalk(context, trigger, worklist, walks, out var visited, out var touched)
            && !TryFindMemberWalk(context, trigger, worklist, walks, out visited, out touched))
        {
            return false;
        }

        walks.Reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.BitsetAndGraphWalk,
            trigger.GetLocation(),
            worklist.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat) + " worklist with visited set '" + visited.Name + "' over " + touched,
            Place(context.ContainingSymbol),
            walks.GraphWalkEntryPoint);
        return true;
    }

    /// <summary>The worklist, a visited set and a model type in one callable, its local functions and lambdas included.</summary>
    private static bool TryFindCallableWalk(
        SyntaxNodeAnalysisContext context,
        InvocationExpressionSyntax trigger,
        INamedTypeSymbol worklist,
        BitsetAndGraphWalkScope walks,
        out VisitedSet visited,
        out string touched)
    {
        var root = CallableRoot(trigger);
        var probe = new VisitedProbe(context.SemanticModel, walks, context.CancellationToken, membersOnly: false, frame: null);
        touched = string.Empty;
        if (!probe.TryFind(root, out visited))
        {
            return false;
        }

        var found = walks.Model(worklist) ?? walks.Model(visited.Type) ?? TouchedModel(root, context.SemanticModel, walks, context.CancellationToken);
        touched = found ?? string.Empty;
        return found is not null;
    }

    /// <summary>
    /// A worklist that is a field or a property, with a visited set that is a field or a property written anywhere
    /// in the same type declaration. One of the two must itself reach a model type.
    /// </summary>
    private static bool TryFindMemberWalk(
        SyntaxNodeAnalysisContext context,
        InvocationExpressionSyntax trigger,
        INamedTypeSymbol worklist,
        BitsetAndGraphWalkScope walks,
        out VisitedSet visited,
        out string touched)
    {
        visited = default;
        touched = string.Empty;
        if (Receiver(trigger) is not { } receiver || trigger.FirstAncestorOrSelf<TypeDeclarationSyntax>() is not { } type)
        {
            return false;
        }

        if (context.SemanticModel.GetSymbolInfo(receiver, context.CancellationToken).Symbol is not (IFieldSymbol or IPropertySymbol))
        {
            return false;
        }

        var probe = new VisitedProbe(context.SemanticModel, walks, context.CancellationToken, membersOnly: true, frame: null);
        if (!probe.TryFind(type, out visited, requireModel: walks.Model(worklist) is null))
        {
            return false;
        }

        var found = walks.Model(worklist) ?? walks.Model(visited.Type);
        touched = found ?? string.Empty;
        return found is not null;
    }

    private static void CheckRecursion(SyntaxNodeAnalysisContext context, InvocationExpressionSyntax call, string name, BitsetAndGraphWalkScope walks)
    {
        if (RecursiveCallable(call, name) is not { } callable)
        {
            return;
        }

        var model = context.SemanticModel;
        var cancellation = context.CancellationToken;
        if (!IsSelfCall(model, call, callable, cancellation) || TypeNames.EnclosingIn(context.ContainingSymbol, walks.GraphWalkOwners) is not null)
        {
            return;
        }

        var probe = new VisitedProbe(model, walks, cancellation, membersOnly: false, frame: callable);
        if (!probe.TryFind(callable, out var visited) && !TryFindSetParameter(callable, model, walks, cancellation, out visited))
        {
            return;
        }

        var touched = walks.Model(visited.Type) ?? RecursiveArgument(call, model, walks, cancellation)
            ?? TouchedModel(callable, model, walks, cancellation);
        if (touched is null)
        {
            return;
        }

        walks.Reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.BitsetAndGraphWalk,
            call.GetLocation(),
            "recursive call of " + name + " with visited set '" + visited.Name + "' over " + touched,
            Place(context.ContainingSymbol),
            walks.GraphWalkEntryPoint);
    }

    /// <summary>
    /// Finds the method, local function or variable-held lambda around a call that has the name that the call
    /// invokes. The search is on names only; <see cref="IsSelfCall"/> confirms the symbol.
    /// </summary>
    private static SyntaxNode? RecursiveCallable(InvocationExpressionSyntax call, string name)
    {
        for (var current = call.Parent; current is not null; current = current.Parent)
        {
            switch (current)
            {
                case MethodDeclarationSyntax method:
                    return method.Identifier.ValueText == name ? method : null;
                case LocalFunctionStatementSyntax local when local.Identifier.ValueText == name:
                    return local;
                case AnonymousFunctionExpressionSyntax lambda when AssignedName(lambda) == name:
                    return lambda;
                case MemberDeclarationSyntax:
                    return null;
            }
        }

        return null;
    }

    private static string? AssignedName(AnonymousFunctionExpressionSyntax lambda) => lambda.Parent switch
    {
        EqualsValueClauseSyntax { Parent: VariableDeclaratorSyntax declarator } => declarator.Identifier.ValueText,
        AssignmentExpressionSyntax { Left: IdentifierNameSyntax target } => target.Identifier.ValueText,
        _ => null,
    };

    private static bool IsSelfCall(SemanticModel model, InvocationExpressionSyntax call, SyntaxNode callable, CancellationToken cancellation)
    {
        if (callable is AnonymousFunctionExpressionSyntax lambda)
        {
            return AssignedSymbol(model, lambda, cancellation) is { } holder
                && SymbolEqualityComparer.Default.Equals(model.GetSymbolInfo(call.Expression, cancellation).Symbol, holder);
        }

        if (model.GetSymbolInfo(call, cancellation).Symbol is not IMethodSymbol called || model.GetDeclaredSymbol(callable, cancellation) is not IMethodSymbol declared)
        {
            return false;
        }

        var target = (called.ReducedFrom ?? called).OriginalDefinition;
        return SymbolEqualityComparer.Default.Equals(target, declared)
            || SymbolEqualityComparer.Default.Equals(target, declared.PartialDefinitionPart);
    }

    private static ISymbol? AssignedSymbol(SemanticModel model, AnonymousFunctionExpressionSyntax lambda, CancellationToken cancellation) => lambda.Parent switch
    {
        EqualsValueClauseSyntax { Parent: VariableDeclaratorSyntax declarator } => model.GetDeclaredSymbol(declarator, cancellation),
        AssignmentExpressionSyntax { Left: IdentifierNameSyntax target } => model.GetSymbolInfo(target, cancellation).Symbol,
        _ => null,
    };

    /// <summary>A recursive callable that takes a set as a parameter carries its visited set from one call to the next.</summary>
    private static bool TryFindSetParameter(
        SyntaxNode callable,
        SemanticModel model,
        BitsetAndGraphWalkScope walks,
        CancellationToken cancellation,
        out VisitedSet visited)
    {
        foreach (var parameter in Parameters(callable))
        {
            if (model.GetDeclaredSymbol(parameter, cancellation) is not { } symbol || walks.Membership(symbol.Type) != BitsetAndGraphWalkCollection.Set)
            {
                continue;
            }

            visited = new VisitedSet(symbol.Name, symbol.Type);
            return true;
        }

        visited = default;
        return false;
    }

    private static IEnumerable<ParameterSyntax> Parameters(SyntaxNode callable) => callable switch
    {
        BaseMethodDeclarationSyntax method => method.ParameterList.Parameters,
        LocalFunctionStatementSyntax local => local.ParameterList.Parameters,
        ParenthesizedLambdaExpressionSyntax lambda => lambda.ParameterList.Parameters,
        SimpleLambdaExpressionSyntax lambda => new[] { lambda.Parameter },
        AnonymousMethodExpressionSyntax { ParameterList: { } list } => list.Parameters,
        _ => Array.Empty<ParameterSyntax>(),
    };

    private static string? RecursiveArgument(
        InvocationExpressionSyntax call,
        SemanticModel model,
        BitsetAndGraphWalkScope walks,
        CancellationToken cancellation)
    {
        foreach (var argument in call.ArgumentList.Arguments)
        {
            if (walks.Model(model.GetTypeInfo(argument.Expression, cancellation).Type) is { } name)
            {
                return name;
            }
        }

        return null;
    }

    /// <summary>
    /// Finds the first model type that the declaration or the body of a callable names: the type of an expression,
    /// of a declared variable or parameter, or a type name. This is how a walk over string ids is tied to the model
    /// whose edges it follows.
    /// </summary>
    /// <remarks>
    /// Reading a property's Type or a method's ContainingType is ordinary semantic analysis. For Roslyn symbols, require a
    /// symbol carried by the worklist, visited state, recursive argument or a model collection used for key lookup. A scalar
    /// metadata read alone is not a graph.
    /// </remarks>
    private static string? TouchedModel(SyntaxNode root, SemanticModel model, BitsetAndGraphWalkScope walks, CancellationToken cancellation)
    {
        foreach (var node in root.DescendantNodesAndSelf(inner => inner == root || inner is not BaseTypeDeclarationSyntax))
        {
            var type = TypeAt(node, model, cancellation);
            var found = walks.Model(type);
            if (found is null)
            {
                continue;
            }

            if (found == nameof(ITypeSymbol) && type is not (IArrayTypeSymbol or INamedTypeSymbol { IsGenericType: true }))
            {
                continue;
            }

            return found;
        }

        return null;
    }

    private static ITypeSymbol? TypeAt(SyntaxNode node, SemanticModel model, CancellationToken cancellation) => node switch
    {
        ParameterSyntax or VariableDeclaratorSyntax or SingleVariableDesignationSyntax or ForEachStatementSyntax
            => DeclaredType(model.GetDeclaredSymbol(node, cancellation)),
        SimpleNameSyntax or MemberAccessExpressionSyntax or ElementAccessExpressionSyntax or InvocationExpressionSyntax
            or BaseObjectCreationExpressionSyntax or ConditionalAccessExpressionSyntax or MemberBindingExpressionSyntax
            => model.GetTypeInfo(node, cancellation).Type,
        _ => null,
    };

    private static ITypeSymbol? DeclaredType(ISymbol? declared) => declared switch
    {
        ILocalSymbol local => local.Type,
        IParameterSymbol parameter => parameter.Type,
        IFieldSymbol field => field.Type,
        _ => null,
    };

    /// <summary>A visited set: the text of the expression that holds it, and its type.</summary>
    private readonly struct VisitedSet
    {
        public VisitedSet(string name, ITypeSymbol type)
        {
            this.Name = name;
            this.Type = type;
        }

        public string Name { get; }

        public ITypeSymbol Type { get; }
    }

    /// <summary>
    /// Looks through one callable, or one type declaration, for a visited set: a set that is marked, or a dictionary
    /// that is both tested and written. It lives for one search on the rare path where a worklist or a recursive
    /// call was found, so it may allocate.
    /// </summary>
    private sealed class VisitedProbe
    {
        private readonly SemanticModel model;
        private readonly BitsetAndGraphWalkScope walks;
        private readonly CancellationToken cancellation;
        private readonly bool membersOnly;
        private readonly SyntaxNode? frame;
        private readonly List<ISymbol> written = new();
        private readonly List<ISymbol> tested = new();

        /// <summary>Initializes a new instance of the <see cref="VisitedProbe"/> class.</summary>
        /// <param name="model">The semantic model of the tree.</param>
        /// <param name="walks">The state of the rule.</param>
        /// <param name="cancellation">The cancellation token.</param>
        /// <param name="membersOnly">Whether only a field or a property can be the visited set.</param>
        /// <param name="frame">
        /// The recursive callable, or <see langword="null"/>. A local that the recursive callable declares is new in
        /// each call, so it cannot be the visited set of the recursion.
        /// </param>
        public VisitedProbe(SemanticModel model, BitsetAndGraphWalkScope walks, CancellationToken cancellation, bool membersOnly, SyntaxNode? frame)
        {
            this.model = model;
            this.walks = walks;
            this.cancellation = cancellation;
            this.membersOnly = membersOnly;
            this.frame = frame;
        }

        /// <summary>Finds the first visited set under a callable or a type declaration, without entering a nested type.</summary>
        /// <param name="root">The callable or the type declaration.</param>
        /// <param name="visited">Receives the visited set.</param>
        /// <param name="requireModel">Whether this set must supply the model type missing from the worklist.</param>
        /// <returns><see langword="true"/> when one was found.</returns>
        public bool TryFind(SyntaxNode root, out VisitedSet visited, bool requireModel = false)
        {
            foreach (var node in root.DescendantNodes(inner => inner == root || inner is not BaseTypeDeclarationSyntax))
            {
                if (this.TryObserve(node, out visited) && (!requireModel || this.walks.Model(visited.Type) is not null))
                {
                    return true;
                }
            }

            visited = default;
            return false;
        }

        private static MembershipRole Role(string? name) => name switch
        {
            "Add" => MembershipRole.Add,
            "UnionWith" => MembershipRole.Union,
            "TryAdd" or "GetOrAdd" or "AddOrUpdate" => MembershipRole.TestAndWrite,
            "SetItem" => MembershipRole.Write,
            "ContainsKey" or "TryGetValue" => MembershipRole.Test,
            _ => MembershipRole.None,
        };

        private static bool Holds(List<ISymbol> symbols, ISymbol symbol)
        {
            foreach (var candidate in symbols)
            {
                if (SymbolEqualityComparer.Default.Equals(candidate, symbol))
                {
                    return true;
                }
            }

            return false;
        }

        private bool TryObserve(SyntaxNode node, out VisitedSet visited)
        {
            visited = default;
            return node switch
            {
                InvocationExpressionSyntax call => this.TryObserveCall(call, out visited),
                AssignmentExpressionSyntax { Left: ElementAccessExpressionSyntax element }
                    => this.walks.Membership(this.model.GetTypeInfo(element.Expression, this.cancellation).Type) == BitsetAndGraphWalkCollection.Dictionary
                        && this.TryPair(element.Expression, this.written, this.tested, out visited),
                _ => false,
            };
        }

        private bool TryObserveCall(InvocationExpressionSyntax call, out VisitedSet visited)
        {
            visited = default;
            var role = Role(SimpleName(call.Expression));
            if (role == MembershipRole.None || Receiver(call) is not { } receiver)
            {
                return false;
            }

            var kind = this.walks.Membership(this.model.GetTypeInfo(receiver, this.cancellation).Type);
            if (kind == BitsetAndGraphWalkCollection.Set)
            {
                return role is MembershipRole.Add or MembershipRole.Union && this.TryAccept(receiver, out visited);
            }

            if (kind != BitsetAndGraphWalkCollection.Dictionary)
            {
                return false;
            }

            return role switch
            {
                MembershipRole.TestAndWrite => this.TryAccept(receiver, out visited),
                MembershipRole.Add or MembershipRole.Write => this.TryPair(receiver, this.written, this.tested, out visited),
                MembershipRole.Test => this.TryPair(receiver, this.tested, this.written, out visited),
                _ => false,
            };
        }

        /// <summary>Records one half of a dictionary's test and write, and accepts the dictionary when the other half is known.</summary>
        private bool TryPair(ExpressionSyntax receiver, List<ISymbol> mine, List<ISymbol> other, out VisitedSet visited)
        {
            visited = default;
            if (this.model.GetSymbolInfo(receiver, this.cancellation).Symbol is not { } symbol)
            {
                return false;
            }

            if (Holds(other, symbol))
            {
                return this.TryAccept(receiver, out visited);
            }

            mine.Add(symbol);
            return false;
        }

        private bool TryAccept(ExpressionSyntax receiver, out VisitedSet visited)
        {
            visited = default;
            var type = this.model.GetTypeInfo(receiver, this.cancellation).Type;
            if (type is null || !this.IsEligible(receiver))
            {
                return false;
            }

            visited = new VisitedSet(receiver.ToString(), type);
            return true;
        }

        private bool IsEligible(ExpressionSyntax receiver)
        {
            if (!this.membersOnly && this.frame is null)
            {
                return true;
            }

            var symbol = this.model.GetSymbolInfo(receiver, this.cancellation).Symbol;
            if (this.membersOnly)
            {
                return symbol is IFieldSymbol or IPropertySymbol;
            }

            if (symbol is not ILocalSymbol local || this.frame is not { } callable)
            {
                return true;
            }

            return !RoslynSymbols.TryGetFirstSyntax<SyntaxNode>(local, this.cancellation, out var declaration)
                || !callable.Span.Contains(declaration.Span);
        }
    }
}
