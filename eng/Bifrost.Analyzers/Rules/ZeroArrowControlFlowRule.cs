// =============================================================================
// <copyright file="ZeroArrowControlFlowRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI019 (U-21): keeps every callable on a line of sight. Five checks run on each callable root, and each one
/// reports its own message: (a) control flow deeper than <see cref="MaxControlFlowDepth"/>, (b) an <c>else</c> after
/// an <c>if</c> body that always exits, (c) a staircase <c>if</c>, (d) a tail-wrapping <c>if</c>, and (e), only in
/// the projects of the <c>hotPathProjects</c> list, a closure that captures a local or a parameter.
/// </summary>
/// <remarks>
/// <para>
/// The rule takes no owners: geometry holds for every type, and an <c>owners</c> entry in the scope is a
/// configuration error. It reads authored sources only. A tree from a source generator (a path that is not rooted)
/// or under <c>obj/</c> is not checked, as for the suppression guard, because nobody can flatten what a third-party
/// generator emits. The checks read one callable at a time and keep no state between callables.
/// </para>
/// <para>
/// <b>Callable root.</b> A root starts at depth 0. The roots are a method, constructor (with its initializer),
/// finalizer, operator, conversion, accessor, an expression-bodied property or indexer, a field, event or property
/// initializer, the argument list of a primary constructor base type, the top-level statements of a file taken as
/// one body, and each <c>static</c> local function wherever it is declared. A lambda, an anonymous method and a
/// non-static local function are not roots: they continue the count of the callable that holds them. Type and
/// namespace nesting add nothing.
/// </para>
/// <para>
/// <b>Depth.</b> The level of a counted construct is one more than the number of counted constructs around it, and
/// a construct of level 3 or more is reported once, at the construct that first passes the maximum, with the
/// deepest level that it holds. A header (a condition, a <c>for</c> header, a <c>catch</c> filter, a <c>using</c>
/// or <c>fixed</c> resource, a <c>switch</c> governing expression) counts at the depth of its statement, and a body
/// counts one deeper. These add one level:
/// </para>
/// <list type="bullet">
/// <item><description>An <c>if</c> that is not a guard clause. The whole chain is one construct: the body of the
/// <c>if</c>, of each <c>else if</c> and of the final <c>else</c> are at the same level.</description></item>
/// <item><description><c>for</c>, <c>foreach</c> (also <c>await foreach</c> and the deconstructing form),
/// <c>while</c> and <c>do</c>.</description></item>
/// <item><description>A <c>switch</c> statement. Its sections add no second level, and a block that is the direct
/// statement of a section adds none.</description></item>
/// <item><description>A <c>try</c> statement. The <c>try</c> block, each <c>catch</c> block and the
/// <c>finally</c> block are at the same level, one deeper than the statement.</description></item>
/// <item><description><c>lock</c>, the statement form of <c>using</c> and <c>fixed</c>, braced or not. A stack of
/// directly nested <c>using</c> or <c>fixed</c> statements is one construct.</description></item>
/// <item><description><c>checked</c>, <c>unchecked</c> and <c>unsafe</c> blocks, and a bare block in a statement
/// list. The plan does not name them; they indent like <c>lock</c>, and the keyword on the member or the
/// expression form costs nothing.</description></item>
/// <item><description>A lambda, an anonymous method (static or not) or a non-static local function declared at
/// depth 1 or more. At depth 0 it adds nothing and its body is at depth 0.</description></item>
/// <item><description>A call of a method of a type in <c>System.Linq</c> (<c>Enumerable</c>, <c>Queryable</c>,
/// <c>ParallelEnumerable</c>, <c>ImmutableArrayExtensions</c>, <c>AsyncEnumerable</c>) or a state-passing overload
/// on <c>Bifrost.Collections.CollectionSearch</c> that takes a lambda or an anonymous method, at any depth. Its arguments are one level deeper, the lambda that it takes is not counted a
/// second time, and its receiver stays at the depth of the call, so a chain of calls is as deep as one call. A
/// call that takes a method group or a delegate value adds nothing. A call that does not bind at all (only in a
/// compilation with missing references, such as the measuring tool) counts by its name.</description></item>
/// <item><description>A query expression, at any depth; its clauses are one level deeper.</description></item>
/// <item><description>A conditional expression inside another conditional expression of the same expression. The
/// first one adds nothing.</description></item>
/// <item><description>A <c>switch</c> expression inside an arm of another <c>switch</c> expression. The first one
/// adds nothing.</description></item>
/// </list>
/// <para>
/// These add nothing: a guard clause, a <c>using</c> declaration, a local declaration, a labeled statement, and
/// the single conditional or <c>switch</c> expression. A lambda body ends the "inside a conditional" and "inside
/// an arm" state, so the first conditional expression of a lambda adds nothing.
/// </para>
/// <para>
/// <b>Guard clause.</b> An <c>if</c> without <c>else</c> whose body is exactly one statement, braced or not, that
/// is a <c>return</c>, <c>throw</c>, <c>continue</c>, <c>break</c>, <c>goto</c> or <c>yield break</c>, or one call
/// of a method marked <c>[DoesNotReturn]</c> (a throw helper). A body of two or more statements that ends in a jump
/// is a block and adds one level; check (d) treats it the same way.
/// </para>
/// <para>
/// <b>Else after exit.</b> An <c>else</c> or <c>else if</c> is reported when the end of the <c>if</c> body cannot
/// be reached: the body ends in a jump or a <c>[DoesNotReturn]</c> call, both branches of its last
/// <c>if</c>/<c>else</c> do, or <c>SemanticModel.AnalyzeControlFlow</c> finds the end point unreachable (a total
/// <c>switch</c>, a <c>try</c>, an endless loop). The compiler does not use <c>[DoesNotReturn]</c> for
/// reachability, so the rule reads the attribute itself.
/// </para>
/// <para>
/// <b>Staircase.</b> An <c>if</c> without <c>else</c>, also an <c>else if</c> link, whose only body statement is
/// an <c>if</c> without <c>else</c>.
/// </para>
/// <para>
/// <b>Tail-wrapping.</b> The tail of a callable body (also of a lambda or local function block) or of a loop body
/// is its last executable statement, or the statement before a last <c>return;</c>, <c>return</c> of a literal or
/// <c>default</c>, <c>yield break;</c> (callable) or <c>continue;</c> (loop). Local function declarations do
/// not change the tail of the enclosing body. The tail passes through
/// <c>lock</c>, <c>using</c>, <c>fixed</c>, <c>checked</c>, <c>unchecked</c>, <c>unsafe</c>, a bare block, a
/// label, and the <c>try</c> and <c>catch</c> blocks of a <c>try</c> statement, because a guard that returns from
/// inside them does the same; it does not pass through <c>finally</c>, an <c>if</c> body or a <c>switch</c>
/// section. An <c>if</c> without <c>else</c> at the tail is reported when its body holds two or more statements or
/// one compound statement. A body of one simple statement, such as <c>if (dirty) Flush();</c>, is valid. A body
/// that is one <c>if</c> without <c>else</c> is reported as a staircase only.
/// </para>
/// <para>
/// <b>Hot-path closure.</b> In a project of the <c>hotPathProjects</c> list, a non-static lambda, anonymous
/// method, query clause or local function that reads or writes a local, a parameter or a range variable of an
/// enclosing callable is reported, once, with the first captured name. A capture of <c>this</c>, of a constant
/// local, and of a primary constructor parameter outside that constructor (it is state of the instance) is not a
/// captured local. The guard reads the operation of each closure that the walk meets, so it has no registration
/// of its own. The plan's preference for a synchronous static helper over an <c>async</c> helper is advice in
/// the message and not a check.
/// </para>
/// </remarks>
internal static class ZeroArrowControlFlowRule
{
    /// <summary>The deepest level of control flow that one callable root may hold. It is not configurable.</summary>
    public const int MaxControlFlowDepth = 2;

    /// <summary>The name of the scope list that holds the projects of the hot-path closure guard.</summary>
    public const string HotPathProjects = "hotPathProjects";

    /// <summary>
    /// Gets the declaration kinds that start a callable root. The analyzer registers <see cref="Analyze"/> for
    /// them, and the measuring tool calls it for the same kinds.
    /// </summary>
    public static ImmutableArray<SyntaxKind> Roots { get; } = ImmutableArray.Create(
        SyntaxKind.MethodDeclaration,
        SyntaxKind.ConstructorDeclaration,
        SyntaxKind.DestructorDeclaration,
        SyntaxKind.OperatorDeclaration,
        SyntaxKind.ConversionOperatorDeclaration,
        SyntaxKind.GetAccessorDeclaration,
        SyntaxKind.SetAccessorDeclaration,
        SyntaxKind.InitAccessorDeclaration,
        SyntaxKind.AddAccessorDeclaration,
        SyntaxKind.RemoveAccessorDeclaration,
        SyntaxKind.PropertyDeclaration,
        SyntaxKind.IndexerDeclaration,
        SyntaxKind.FieldDeclaration,
        SyntaxKind.EventFieldDeclaration,
        SyntaxKind.PrimaryConstructorBaseType,
        SyntaxKind.CompilationUnit);

    /// <summary>
    /// Gets the names of the string lists that the rule reads from the <c>lists</c> object of its scope with
    /// <see cref="RuleScope.List"/>. The scope file may carry no other list name for this rule.
    /// </summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray.Create(HotPathProjects);

    /// <summary>
    /// Gets the names of the values that the rule reads from the <c>settings</c> object of its scope with
    /// <see cref="RuleScope.Setting"/>. The scope file may carry no other setting name for this rule.
    /// </summary>
    public static ImmutableArray<string> SettingNames { get; } = ImmutableArray<string>.Empty;

    /// <summary>Registers BFI019 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems, which the analyzer reports as the configuration diagnostic.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        BfiSymbolCache symbols,
        RuleReporter reporter,
        List<string> problems)
    {
        _ = symbols;
        if (!scope.Owners.IsEmpty)
        {
            problems.Add("rule '" + scope.Id + "' takes no owners: the zero-arrow geometry holds for every type");
        }

        var hot = false;
        foreach (var project in scope.List(HotPathProjects))
        {
            hot |= string.Equals(project, start.Compilation.AssemblyName, StringComparison.Ordinal);
            if (!scope.Projects.Contains(project))
            {
                problems.Add("rule '" + scope.Id + "' list '" + HotPathProjects + "' names '" + project + "', which is not one of its projects");
            }
        }

        start.RegisterSyntaxNodeAction(context => Analyze(context, reporter, hot), Roots);
    }

    /// <summary>
    /// Runs every check on one callable root. It is the whole rule: the analyzer calls it for each declaration of
    /// one of the <see cref="Roots"/> kinds, and so does the measuring tool, which has no checks of its own.
    /// </summary>
    /// <param name="context">The context of a declaration of one of the <see cref="Roots"/> kinds.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="hotPath">Whether the hot-path closure guard, check (e), applies to the project.</param>
    public static void Analyze(SyntaxNodeAnalysisContext context, RuleReporter reporter, bool hotPath)
    {
        if (!IsAuthored(context.Node.SyntaxTree))
        {
            return;
        }

        new ZeroArrowWalker(context, reporter, hotPath).Root(context.Node);
    }

    /// <summary>
    /// Tells whether a tree holds authored source. A tree that a source generator adds has a path that is not
    /// rooted, and a tree under <c>obj/</c> is build output; neither is checked.
    /// </summary>
    /// <param name="tree">The syntax tree.</param>
    /// <returns><see langword="true"/> when the rule checks the tree.</returns>
    public static bool IsAuthored(SyntaxTree tree)
    {
        var path = tree.FilePath;
        return System.IO.Path.IsPathRooted(path)
            && path.IndexOf("/obj/", StringComparison.Ordinal) < 0
            && path.IndexOf("\\obj\\", StringComparison.Ordinal) < 0;
    }

    /// <summary>Names the callable that holds a node, such as <c>Dispatcher.DrainAsync</c> or <c>Dispatcher.DrainAsync.Local</c>.</summary>
    /// <param name="node">The node of a diagnostic.</param>
    /// <returns>The type and member, with each enclosing local function, for argument <c>{1}</c> of the message.</returns>
    public static string Place(SyntaxNode node)
    {
        var name = string.Empty;
        for (var current = node; current is not null; current = current.Parent)
        {
            var segment = Segment(current);
            if (segment is null)
            {
                continue;
            }

            name = name.Length == 0 ? segment : segment + "." + name;
            if (current is BaseTypeDeclarationSyntax)
            {
                return name;
            }
        }

        return name.Length == 0 ? "top-level statements" : name;
    }

    private static string? Segment(SyntaxNode node) =>
        node switch
        {
            BaseTypeDeclarationSyntax type => type.Identifier.ValueText,
            MethodDeclarationSyntax method => method.Identifier.ValueText,
            LocalFunctionStatementSyntax local => local.Identifier.ValueText,
            PropertyDeclarationSyntax property => property.Identifier.ValueText,
            EventDeclarationSyntax @event => @event.Identifier.ValueText,
            VariableDeclaratorSyntax { Parent.Parent: BaseFieldDeclarationSyntax } field => field.Identifier.ValueText,
            AccessorDeclarationSyntax accessor => accessor.Keyword.ValueText,
            ConstructorDeclarationSyntax => "constructor",
            DestructorDeclarationSyntax => "finalizer",
            IndexerDeclarationSyntax => "this[]",
            OperatorDeclarationSyntax @operator => "operator " + @operator.OperatorToken.ValueText,
            ConversionOperatorDeclarationSyntax => "conversion operator",
            _ => null,
        };
}
