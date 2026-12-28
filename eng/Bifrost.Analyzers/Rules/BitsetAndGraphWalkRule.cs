// =============================================================================
// <copyright file="BitsetAndGraphWalkRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI024 (U-21): keeps bitset iteration and model graph walks in the shared collection owners. It has three
/// clauses, and each reports at the call that proves the pattern.
/// </summary>
/// <remarks>
/// <para>
/// <b>Clause A, the bit-scan loop.</b> A call of a static <c>TrailingZeroCount</c>, <c>LeadingZeroCount</c> or
/// <c>Log2</c> (of <c>BitOperations</c>, an integer type, its generic math interface or a hardware intrinsic) fails
/// when one of its enclosing loops in the same callable also clears a bit of the scanned variable. The scanned
/// variable is a local, a parameter, a field, a property or an array element that the argument reads. The loop is
/// the nearest <c>while</c>, <c>do</c>, <c>for</c> or <c>foreach</c> that carries the variable (a local that the
/// loop body declares starts anew in each pass, so it is not carried) and that writes it with <c>x &amp;= e</c>,
/// <c>x ^= e</c>, <c>x = e</c> where <c>e</c> is an <c>&amp;</c> or <c>^</c> over <c>x</c>, <c>x - bit</c> or
/// <c>ResetLowestSetBit(x)</c>, or <c>x -= bit</c>, where <c>bit</c> is a shift or an <c>&amp;</c> over <c>x</c>.
/// A local that the loop declares from such an expression counts once (<c>var next = x &amp; (x - 1); x = next;</c>).
/// The owners are the <c>bitsetOwners</c> list.
/// </para>
/// <para>
/// The one exception is an atomic compare-and-swap loop: the loop holds a call of
/// <c>Interlocked.CompareExchange</c> with an argument that reads the scanned variable. No other
/// <c>Interlocked</c> method opens the exception, so a counter increment in the loop does not turn the rule off.
/// </para>
/// <para>
/// <b>Clause B, the worklist walk.</b> A removal from a worklist fails when its callable also maintains a visited
/// set and touches a model type. The removal is <c>Dequeue</c>, <c>TryDequeue</c>, <c>Pop</c> or <c>TryPop</c> of
/// <c>Queue&lt;T&gt;</c> or <c>Stack&lt;T&gt;</c>; <c>RemoveAt(0)</c> or <c>RemoveAt(list.Count - 1)</c> of
/// <c>List&lt;T&gt;</c>; or the first <c>Add</c> or <c>AddRange</c> to a <c>List&lt;T&gt;</c> inside a
/// <c>for</c>, <c>while</c> or <c>do</c> loop whose condition reads the <c>Count</c> of the same list. The callable
/// is the whole member, with its local functions and lambdas. A visited set is a set (<c>ISet&lt;T&gt;</c> or
/// <c>IImmutableSet&lt;T&gt;</c>) that the callable calls <c>Add</c> or <c>UnionWith</c> on, or a dictionary
/// (<c>IDictionary&lt;TKey, TValue&gt;</c> or <c>IImmutableDictionary&lt;TKey, TValue&gt;</c>) that the callable both
/// tests and writes: <c>TryAdd</c>, <c>GetOrAdd</c> or <c>AddOrUpdate</c> alone, or <c>ContainsKey</c> or
/// <c>TryGetValue</c> with <c>Add</c>, <c>SetItem</c> or an indexer assignment. A dictionary that is only read is a
/// lookup table, and one that is only written is a result, so neither is a visited set.
/// </para>
/// <para>
/// The callable touches a model type when the element type of the worklist or a type argument of the visited set
/// reaches one, or (the node identity is often a string id) when the declaration or the body of the callable holds
/// an expression, a declared variable or a type name whose type reaches one. A type reaches a model type when it
/// is one of the <c>modelTypes</c> list, implements or derives from one, or carries one as an array element, a
/// tuple component, a type argument or a type parameter constraint. So <c>nodes.TryGetValue(key, out var node)</c>
/// over a <c>Dictionary&lt;string, NodeDefinition&gt;</c> and <c>node.Edges</c> both make a string-keyed walk a
/// model walk, and a worklist over integers, identifiers or solver state in a callable that names no model type
/// stays free.
/// </para>
/// <para>
/// A worklist that is a field or a property also pairs with a visited set that is a field or a property written in
/// another member of the same type declaration. There the element type of the worklist or a type argument of the
/// visited set must itself reach a model type, because a type as a whole names too many types to prove a walk.
/// </para>
/// <para>
/// <b>Clause C, the recursive walk.</b> A call of a method, a local function or a lambda held in a variable from
/// inside itself fails when the callable takes a set as a parameter, or maintains (as in clause B) a visited set
/// that it does not declare itself, that is a parameter, a captured variable, a field or a property; and the
/// visited set or the callable touches a model type as in clause B. Recursion through a second method is not
/// direct and is not reported.
/// </para>
/// <para>
/// The owners of clauses B and C are the <c>graphWalkOwners</c> list. The two owner lists are separate on
/// purpose: <c>BitMask64</c> may not hold a graph walk, and a graph walk owner may not hold a bit-scan loop.
/// </para>
/// <para>
/// Decisions where the plan left room. The loop condition is not part of clause A, so <c>while (true)</c> with an
/// inner <c>break</c> and a <c>for</c> loop that clears the bit in its incrementor are covered. A shift
/// (<c>x &gt;&gt;= n</c>) is not a bit clear, which leaves a binary GCD free. <c>PriorityQueue</c>, the concurrent
/// and the immutable queues and stacks are not worklists. The visited set needs a write in the callable, so a set
/// that the callable only reads, or only passes on, does not count.
/// </para>
/// </remarks>
internal static partial class BitsetAndGraphWalkRule
{
    private const string BitsetOwnersList = "bitsetOwners";
    private const string GraphWalkOwnersList = "graphWalkOwners";
    private const string ModelTypesList = "modelTypes";
    private const string BitsetEntryPointSetting = "bitsetEntryPoint";
    private const string GraphWalkEntryPointSetting = "graphWalkEntryPoint";

    /// <summary>
    /// Gets the names of the string lists that the rule reads from the <c>lists</c> object of its scope with
    /// <see cref="RuleScope.List"/>: the owners of a bit-scan loop, the owners of a model graph walk, and the graph
    /// and syntax model types. The scope file may carry no other list name for this rule.
    /// </summary>
    public static ImmutableArray<string> ListNames { get; } =
        ImmutableArray.Create(BitsetOwnersList, GraphWalkOwnersList, ModelTypesList);

    /// <summary>
    /// Gets the names of the values that the rule reads from the <c>settings</c> object of its scope with
    /// <see cref="RuleScope.Setting"/>: the entry point that a bit-scan diagnostic names and the one that a graph
    /// walk diagnostic names. Each falls back to the <c>entryPoint</c> of the scope.
    /// </summary>
    public static ImmutableArray<string> SettingNames { get; } =
        ImmutableArray.Create(BitsetEntryPointSetting, GraphWalkEntryPointSetting);

    /// <summary>Registers BFI024 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems, which the analyzer reports as the configuration diagnostic.</param>
    /// <remarks>
    /// The rule registers one syntax action, for invocations. It compares the invoked name with a few constant names
    /// first, and asks the semantic model only for a call that passes: a bit scan inside a loop, a removal from a
    /// collection, an append inside a loop over the same list, or a call of the enclosing callable by its own name.
    /// </remarks>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        BfiSymbolCache symbols,
        RuleReporter reporter,
        List<string> problems)
    {
        if (!scope.Owners.IsEmpty || !scope.Symbols.IsEmpty || !scope.Restrictions.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' takes its owners from the lists '" + BitsetOwnersList + "' and '" + GraphWalkOwnersList
                + "'; it reads no 'owners', 'symbols' or 'restrictions'");
        }

        var modelTypes = scope.List(ModelTypesList);
        if (modelTypes.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' is active but its list '" + ModelTypesList + "' names no model type");
        }

        var walks = new BitsetAndGraphWalkScope(
            scope,
            symbols,
            reporter,
            scope.List(BitsetOwnersList),
            scope.List(GraphWalkOwnersList),
            modelTypes,
            scope.Setting(BitsetEntryPointSetting),
            scope.Setting(GraphWalkEntryPointSetting));
        start.RegisterSyntaxNodeAction(context => Analyze(context, walks), SyntaxKind.InvocationExpression);
    }

    private static void Analyze(SyntaxNodeAnalysisContext context, BitsetAndGraphWalkScope walks)
    {
        var invocation = (InvocationExpressionSyntax)context.Node;
        var name = SimpleName(invocation.Expression);
        if (name is null)
        {
            return;
        }

        var reported = name switch
        {
            "TrailingZeroCount" or "LeadingZeroCount" or "Log2" => CheckBitScan(context, invocation, walks),
            "Dequeue" or "TryDequeue" or "Pop" or "TryPop" => CheckRemoval(context, invocation, walks),
            "RemoveAt" => CheckListPop(context, invocation, walks),
            "Add" or "AddRange" => CheckListAppend(context, invocation, walks),
            _ => false,
        };
        if (!reported)
        {
            CheckRecursion(context, invocation, name, walks);
        }
    }

    private static string? SimpleName(ExpressionSyntax expression) => expression switch
    {
        SimpleNameSyntax simple => simple.Identifier.ValueText,
        MemberAccessExpressionSyntax access => access.Name.Identifier.ValueText,
        MemberBindingExpressionSyntax binding => binding.Name.Identifier.ValueText,
        _ => null,
    };

    /// <summary>Finds the expression that a call is made on; a call on the implicit <c>this</c> has none.</summary>
    private static ExpressionSyntax? Receiver(InvocationExpressionSyntax invocation) => invocation.Expression switch
    {
        MemberAccessExpressionSyntax access => access.Expression,
        MemberBindingExpressionSyntax => ConditionalReceiver(invocation),
        _ => null,
    };

    private static ExpressionSyntax? ConditionalReceiver(SyntaxNode bound)
    {
        for (var current = bound.Parent; current is not null and not StatementSyntax; current = current.Parent)
        {
            if (current is ConditionalAccessExpressionSyntax conditional && conditional.WhenNotNull.Span.Contains(bound.Span))
            {
                return conditional.Expression;
            }
        }

        return null;
    }

    /// <summary>
    /// Finds the nearest loop around a node inside the same callable. A lambda, a local function and a member end
    /// the search, because their code does not run as a pass of an outer loop.
    /// </summary>
    private static StatementSyntax? EnclosingLoop(SyntaxNode node)
    {
        for (var current = node.Parent; current is not null; current = current.Parent)
        {
            switch (current)
            {
                case WhileStatementSyntax or DoStatementSyntax or ForStatementSyntax or CommonForEachStatementSyntax:
                    return (StatementSyntax)current;
                case AnonymousFunctionExpressionSyntax or LocalFunctionStatementSyntax or MemberDeclarationSyntax:
                    return null;
            }
        }

        return null;
    }

    /// <summary>
    /// Finds the member that holds a node: the outermost declaration below a type or a namespace, so its local
    /// functions and lambdas are part of it. Top-level statements share one callable, the compilation unit.
    /// </summary>
    private static SyntaxNode CallableRoot(SyntaxNode node)
    {
        var current = node;
        while (current.Parent is { } parent && parent is not (BaseTypeDeclarationSyntax or BaseNamespaceDeclarationSyntax or CompilationUnitSyntax))
        {
            current = parent;
        }

        return current is GlobalStatementSyntax ? current.Parent ?? current : current;
    }

    private static string Place(ISymbol? containing)
    {
        if (containing is null)
        {
            return "this code";
        }

        return containing.ContainingType is { } type ? type.Name + "." + containing.Name : containing.Name;
    }
}
