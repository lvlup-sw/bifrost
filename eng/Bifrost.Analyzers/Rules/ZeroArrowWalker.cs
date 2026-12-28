// =============================================================================
// <copyright file="ZeroArrowWalker.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Generic;
using System.Globalization;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Walks one callable root for <see cref="ZeroArrowControlFlowRule"/>. Each visit returns the deepest level that
/// it found, so the construct that first passes the maximum can name it. The walk is one recursive pass over the
/// syntax, holds no state besides its arguments, and asks the semantic model only for a LINQ call that takes a
/// lambda, a possible <c>[DoesNotReturn]</c> call where the answer can change a result, the end point of a
/// compound <c>if</c> body that has an <c>else</c>, and, in a hot-path project, the operation of a closure.
/// </summary>
internal readonly struct ZeroArrowWalker
{
    private const string BlockFix = "guard clauses, or a private static helper that holds the inner block,";
    private const string LoopFix = "a loop in a private static helper (a LINQ call that takes a lambda counts as a loop)";
    private const string ExpressionFix = "a named local or a helper method for the inner expression";
    private const string ElseFix = "the else body on the left margin after the if, without else,";
    private const string StaircaseFix = "one condition joined with && or a recursive pattern, or sequential guard clauses,";
    private const string TailFix = "the inverted condition as a guard clause that exits, with the body on the left margin,";
    private const string LinqShape = "LINQ call";
    private const string QueryShape = "query expression";
    private const string NestedConditionalShape = "nested conditional expression";
    private const string NestedSwitchShape = "nested switch expression";
    private const string NoReturnAttribute = "DoesNotReturnAttribute";

    /// <summary>
    /// The names of the <c>System.Linq</c> methods that take a delegate, with their <c>Async</c> forms. The set
    /// only decides which calls the semantic model is asked about; the bound method owner decides the count.
    /// </summary>
    private static readonly HashSet<string> LinqNames = LinqNameSet();

    private readonly SyntaxNodeAnalysisContext context;
    private readonly RuleReporter reporter;
    private readonly bool hotPath;

    /// <summary>Initializes a new instance of the <see cref="ZeroArrowWalker"/> struct.</summary>
    /// <param name="context">The context of the root declaration.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="hotPath">Whether the hot-path closure guard applies.</param>
    public ZeroArrowWalker(SyntaxNodeAnalysisContext context, RuleReporter reporter, bool hotPath)
    {
        this.context = context;
        this.reporter = reporter;
        this.hotPath = hotPath;
    }

    /// <summary>The expression states that make the next conditional or <c>switch</c> expression a nested one.</summary>
    [Flags]
    private enum Within
    {
        /// <summary>Neither inside a conditional expression nor inside an arm.</summary>
        None = 0,

        /// <summary>Inside a conditional expression.</summary>
        Conditional = 1,

        /// <summary>Inside an arm of a <c>switch</c> expression.</summary>
        Arm = 2,
    }

    /// <summary>The body whose last statement a statement list is.</summary>
    private enum Tail
    {
        /// <summary>Not the end of a callable or a loop body.</summary>
        None,

        /// <summary>The end of a callable body, which a guard leaves with <c>return</c>.</summary>
        Callable,

        /// <summary>The end of a loop body, which a guard leaves with <c>continue</c>.</summary>
        Loop,
    }

    /// <summary>Checks one callable root.</summary>
    /// <param name="node">A declaration of one of the kinds that the rule registers.</param>
    public void Root(SyntaxNode node)
    {
        switch (node)
        {
            case BaseMethodDeclarationSyntax method:
                this.Expression((method as ConstructorDeclarationSyntax)?.Initializer, 0, Within.None);
                this.Callable(method.Body, method.ExpressionBody, 0);
                return;
            case AccessorDeclarationSyntax accessor:
                this.Callable(accessor.Body, accessor.ExpressionBody, 0);
                return;
            case PropertyDeclarationSyntax property:
                this.Expression(property.ExpressionBody, 0, Within.None);
                this.Expression(property.Initializer, 0, Within.None);
                return;
            case IndexerDeclarationSyntax indexer:
                this.Expression(indexer.ExpressionBody, 0, Within.None);
                return;
            case BaseFieldDeclarationSyntax field:
                this.Expression(field.Declaration, 0, Within.None);
                return;
            case PrimaryConstructorBaseTypeSyntax primary:
                this.Expression(primary.ArgumentList, 0, Within.None);
                return;
            case CompilationUnitSyntax unit:
                this.TopLevel(unit);
                return;
        }
    }

    private static HashSet<string> LinqNameSet()
    {
        string[] names =
        [
            "Aggregate", "AggregateBy", "All", "Any", "Average", "Count", "CountBy", "DistinctBy", "ExceptBy", "First",
            "FirstOrDefault", "ForAll", "GroupBy", "GroupJoin", "IntersectBy", "Join", "Last", "LastOrDefault",
            "LeftJoin", "LongCount", "Max", "MaxBy", "Min", "MinBy", "OrderBy", "OrderByDescending", "RightJoin",
            "Select", "SelectMany", "Single", "SingleOrDefault", "SkipWhile", "Sum", "TakeWhile", "ThenBy",
            "ThenByDescending", "ToDictionary", "ToLookup", "UnionBy", "Where", "Zip",
        ];
        var set = new HashSet<string>(StringComparer.Ordinal);
        foreach (var name in names)
        {
            set.Add(name);
            set.Add(name + "Async");
        }

        return set;
    }

    private static StatementSyntax? Sole(StatementSyntax body)
    {
        if (body is not BlockSyntax block)
        {
            return body;
        }

        return block.Statements.Count == 1 ? block.Statements[0] : null;
    }

    private static bool IsJump(SyntaxKind kind) =>
        kind is SyntaxKind.ReturnStatement
            or SyntaxKind.ThrowStatement
            or SyntaxKind.BreakStatement
            or SyntaxKind.ContinueStatement
            or SyntaxKind.GotoStatement
            or SyntaxKind.GotoCaseStatement
            or SyntaxKind.GotoDefaultStatement
            or SyntaxKind.YieldBreakStatement;

    private static bool IsCompound(SyntaxKind kind) =>
        kind is SyntaxKind.IfStatement
            or SyntaxKind.ForStatement
            or SyntaxKind.ForEachStatement
            or SyntaxKind.ForEachVariableStatement
            or SyntaxKind.WhileStatement
            or SyntaxKind.DoStatement
            or SyntaxKind.SwitchStatement
            or SyntaxKind.TryStatement
            or SyntaxKind.LockStatement
            or SyntaxKind.UsingStatement
            or SyntaxKind.FixedStatement
            or SyntaxKind.CheckedStatement
            or SyntaxKind.UncheckedStatement
            or SyntaxKind.UnsafeStatement
            or SyntaxKind.Block;

    private static string Keyword(StatementSyntax statement) =>
        statement is BlockSyntax ? "block" : statement.GetFirstToken().ValueText;

    private static bool IsTrailingExit(StatementSyntax statement, Tail tail)
    {
        if (statement.IsKind(SyntaxKind.ContinueStatement))
        {
            return tail == Tail.Loop;
        }

        if (statement.IsKind(SyntaxKind.YieldBreakStatement))
        {
            return tail == Tail.Callable;
        }

        return statement is ReturnStatementSyntax exit && (exit.Expression is null || IsLiteral(exit.Expression));
    }

    private static bool IsLiteral(ExpressionSyntax expression)
    {
        var literal = RoslynUnwrap.TransparentSyntax(expression);
        while (literal is PrefixUnaryExpressionSyntax { RawKind: (int)SyntaxKind.UnaryMinusExpression or (int)SyntaxKind.UnaryPlusExpression } signed)
        {
            literal = RoslynUnwrap.TransparentSyntax(signed.Operand);
        }

        return literal is LiteralExpressionSyntax or DefaultExpressionSyntax;
    }

    private static ExpressionSyntax Unwrap(ExpressionSyntax expression) => RoslynUnwrap.Parens(expression) ?? expression;

    private static bool TakesLambda(InvocationExpressionSyntax invocation)
    {
        foreach (var argument in invocation.ArgumentList.Arguments)
        {
            if (Unwrap(argument.Expression) is AnonymousFunctionExpressionSyntax)
            {
                return true;
            }
        }

        return false;
    }

    private static SyntaxToken CalledName(InvocationExpressionSyntax invocation) =>
        invocation.Expression switch
        {
            MemberAccessExpressionSyntax access => access.Name.Identifier,
            MemberBindingExpressionSyntax binding => binding.Name.Identifier,
            SimpleNameSyntax name => name.Identifier,
            _ => default,
        };

    private static bool IsSequenceOperator(ISymbol? symbol) =>
        symbol?.ContainingType is { } owner &&
        (owner.ContainingNamespace is
        {
            Name: "Linq",
            ContainingNamespace: { Name: "System", ContainingNamespace.IsGlobalNamespace: true },
        } || (owner.Name == "CollectionSearch" && TypeNames.FullName(owner) == "Bifrost.Collections.CollectionSearch"));

    private static bool AnySequenceOperator(SymbolInfo info)
    {
        foreach (var candidate in info.CandidateSymbols)
        {
            if (IsSequenceOperator(candidate))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Tells whether a node holds an expression that the depth count can see: a lambda, a query, a conditional or a <c>switch</c> expression.</summary>
    private static bool MayCount(SyntaxNode node)
    {
        if (node is AnonymousFunctionExpressionSyntax or QueryExpressionSyntax or ConditionalExpressionSyntax or SwitchExpressionSyntax)
        {
            return true;
        }

        foreach (var child in node.ChildNodesAndTokens())
        {
            if (child.AsNode() is { } inner && MayCount(inner))
            {
                return true;
            }
        }

        return false;
    }

    private static string Fix(string shape)
    {
        if (shape is LinqShape or QueryShape)
        {
            return LoopFix;
        }

        return shape is NestedConditionalShape or NestedSwitchShape ? ExpressionFix : BlockFix;
    }

    private static string Describe(SyntaxToken anchor, string shape, int level, int deepest)
    {
        var name = shape == LinqShape ? shape + " " + anchor.ValueText : shape;
        return name
            + " at control-flow depth " + level.ToString(CultureInfo.InvariantCulture)
            + ", deepest " + deepest.ToString(CultureInfo.InvariantCulture)
            + ", maximum " + ZeroArrowControlFlowRule.MaxControlFlowDepth.ToString(CultureInfo.InvariantCulture);
    }

    private void Report(SyntaxToken anchor, string shape, string fix) =>
        this.reporter.Report(
            this.context.ReportDiagnostic,
            BfiCatalog.ZeroArrowControlFlow,
            anchor.GetLocation(),
            shape,
            ZeroArrowControlFlowRule.Place(anchor.Parent ?? this.context.Node),
            fix);

    /// <summary>Closes a counted construct: reports it when it is the first past the maximum, and returns the deepest level.</summary>
    private int Counted(SyntaxToken anchor, string shape, int level, int inner)
    {
        var deepest = Math.Max(level, inner);
        if (level == ZeroArrowControlFlowRule.MaxControlFlowDepth + 1)
        {
            this.Report(anchor, Describe(anchor, shape, level, deepest), Fix(shape));
        }

        return deepest;
    }

    private void TopLevel(CompilationUnitSyntax unit)
    {
        StatementSyntax? last = null;
        StatementSyntax? previous = null;
        foreach (var member in unit.Members)
        {
            if (member is not GlobalStatementSyntax global)
            {
                continue;
            }

            this.Statement(global.Statement, 0);
            if (global.Statement is LocalFunctionStatementSyntax)
            {
                continue;
            }

            previous = last;
            last = global.Statement;
        }

        if (last is null)
        {
            return;
        }

        this.TailStatement(previous is not null && IsTrailingExit(last, Tail.Callable) ? previous : last, Tail.Callable);
    }

    private int Callable(BlockSyntax? body, ArrowExpressionClauseSyntax? expression, int depth) =>
        body is null
            ? this.Expression(expression, depth, Within.None)
            : this.Statements(body.Statements, depth, Tail.Callable);

    private int Statements(SyntaxList<StatementSyntax> statements, int depth, Tail tail)
    {
        var deepest = depth;
        foreach (var statement in statements)
        {
            deepest = Math.Max(deepest, this.Statement(statement, depth));
        }

        this.TailOfList(statements, tail);
        return deepest;
    }

    /// <summary>Visits the embedded statement of a counted construct at the level of that construct.</summary>
    private int Body(StatementSyntax body, int level, Tail tail)
    {
        if (body is BlockSyntax block)
        {
            return this.Statements(block.Statements, level, tail);
        }

        this.TailStatement(body, tail);
        return this.Statement(body, level);
    }

    private int Statement(StatementSyntax statement, int depth)
    {
        switch (statement.Kind())
        {
            case SyntaxKind.IfStatement:
                return this.If((IfStatementSyntax)statement, depth);
            case SyntaxKind.ForStatement:
                return this.For((ForStatementSyntax)statement, depth);
            case SyntaxKind.ForEachStatement:
            case SyntaxKind.ForEachVariableStatement:
                return this.ForEach((CommonForEachStatementSyntax)statement, depth);
            case SyntaxKind.WhileStatement:
                return this.While((WhileStatementSyntax)statement, depth);
            case SyntaxKind.DoStatement:
                return this.Do((DoStatementSyntax)statement, depth);
            case SyntaxKind.SwitchStatement:
                return this.Switch((SwitchStatementSyntax)statement, depth);
            case SyntaxKind.TryStatement:
                return this.Try((TryStatementSyntax)statement, depth);
            case SyntaxKind.LockStatement:
                return this.Lock((LockStatementSyntax)statement, depth);
            case SyntaxKind.UsingStatement:
                return this.Using((UsingStatementSyntax)statement, depth);
            case SyntaxKind.FixedStatement:
                return this.Fixed((FixedStatementSyntax)statement, depth);
            case SyntaxKind.CheckedStatement:
            case SyntaxKind.UncheckedStatement:
                return this.Context(statement, ((CheckedStatementSyntax)statement).Block, depth);
            case SyntaxKind.UnsafeStatement:
                return this.Context(statement, ((UnsafeStatementSyntax)statement).Block, depth);
            case SyntaxKind.Block:
                return this.Context(statement, (BlockSyntax)statement, depth);
            case SyntaxKind.LocalFunctionStatement:
                return this.LocalFunction((LocalFunctionStatementSyntax)statement, depth);
            default:
                return this.Parts(statement, depth);
        }
    }

    /// <summary>Visits a statement that opens no level: its expressions and, for a label, its statement, at the same depth.</summary>
    private int Parts(SyntaxNode statement, int depth)
    {
        var deepest = depth;
        foreach (var child in statement.ChildNodesAndTokens())
        {
            if (child.AsNode() is not { } part)
            {
                continue;
            }

            var inner = part is StatementSyntax nested ? this.Statement(nested, depth) : this.Expression(part, depth, Within.None);
            deepest = Math.Max(deepest, inner);
        }

        return deepest;
    }

    private int If(IfStatementSyntax head, int depth)
    {
        if (head.Else is null && Sole(head.Statement) is { } only && this.IsGuard(only, depth))
        {
            return Math.Max(this.Expression(head.Condition, depth, Within.None), this.Parts(only, depth));
        }

        var deepest = depth;
        for (var link = head; link is not null; link = link.Else?.Statement as IfStatementSyntax)
        {
            deepest = Math.Max(deepest, this.Link(link, depth));
        }

        return this.Counted(head.IfKeyword, "if", depth + 1, deepest);
    }

    private int Link(IfStatementSyntax link, int depth)
    {
        this.Staircase(link);
        this.ElseAfterExit(link);
        var deepest = Math.Max(
            this.Expression(link.Condition, depth, Within.None),
            this.Body(link.Statement, depth + 1, Tail.None));
        if (link.Else is { Statement: not IfStatementSyntax } last)
        {
            deepest = Math.Max(deepest, this.Body(last.Statement, depth + 1, Tail.None));
        }

        return deepest;
    }

    /// <summary>
    /// Tells whether the only statement of an <c>if</c> without <c>else</c> makes it a guard clause. A call is
    /// looked up only where the answer can change a result: at the maximum depth or deeper, where a block would be
    /// reported or would change the deepest level of a report, or when its arguments hold an expression that
    /// counts. Anywhere else a guard and a block of one call give the same findings.
    /// </summary>
    private bool IsGuard(StatementSyntax only, int depth)
    {
        if (IsJump(only.Kind()))
        {
            return true;
        }

        return only is ExpressionStatementSyntax { Expression: InvocationExpressionSyntax call }
            && (depth >= ZeroArrowControlFlowRule.MaxControlFlowDepth || MayCount(call))
            && this.IsNoReturnCall(only);
    }

    private bool IsNoReturnCall(StatementSyntax statement)
    {
        if (statement is not ExpressionStatementSyntax { Expression: InvocationExpressionSyntax call })
        {
            return false;
        }

        if (this.context.SemanticModel.GetSymbolInfo(call, this.context.CancellationToken).Symbol is not IMethodSymbol method)
        {
            return false;
        }

        foreach (var attribute in method.GetAttributes())
        {
            if (attribute.AttributeClass is { Name: NoReturnAttribute, ContainingNamespace.Name: "CodeAnalysis" })
            {
                return true;
            }
        }

        return false;
    }

    private void Staircase(IfStatementSyntax link)
    {
        if (link.Else is not null || Sole(link.Statement) is not IfStatementSyntax { Else: null })
        {
            return;
        }

        this.Report(link.IfKeyword, "staircase if, an if whose only statement is another if,", StaircaseFix);
    }

    private void ElseAfterExit(IfStatementSyntax link)
    {
        if (link.Else is not { } after || !this.CannotComplete(link.Statement))
        {
            return;
        }

        this.Report(after.ElseKeyword, "else after an if body that always exits", ElseFix);
    }

    /// <summary>Tells whether the end point of a statement cannot be reached.</summary>
    private bool CannotComplete(StatementSyntax statement)
    {
        var kind = statement.Kind();
        if (IsJump(kind))
        {
            return true;
        }

        if (kind == SyntaxKind.ExpressionStatement)
        {
            return this.IsNoReturnCall(statement);
        }

        return IsCompound(kind) && (this.EndsInExit(statement) || this.EndPointIsUnreachable(statement));
    }

    /// <summary>The structural part of <see cref="CannotComplete"/>, which also sees a <c>[DoesNotReturn]</c> call.</summary>
    private bool EndsInExit(StatementSyntax statement)
    {
        switch (statement)
        {
            case BlockSyntax block:
                return block.Statements.Count > 0 && this.CannotComplete(block.Statements[block.Statements.Count - 1]);
            case IfStatementSyntax { Else: { } other } branch:
                return this.CannotComplete(branch.Statement) && this.CannotComplete(other.Statement);
            case LockStatementSyntax locked:
                return this.CannotComplete(locked.Statement);
            case UsingStatementSyntax scoped:
                return this.CannotComplete(scoped.Statement);
            case FixedStatementSyntax pinned:
                return this.CannotComplete(pinned.Statement);
            case CheckedStatementSyntax @checked:
                return this.CannotComplete(@checked.Block);
            case UnsafeStatementSyntax @unsafe:
                return this.CannotComplete(@unsafe.Block);
            default:
                return false;
        }
    }

    private bool EndPointIsUnreachable(StatementSyntax statement) =>
        this.context.SemanticModel.AnalyzeControlFlow(statement) is { Succeeded: true, EndPointIsReachable: false };

    private void TailOfList(SyntaxList<StatementSyntax> statements, Tail tail)
    {
        if (tail == Tail.None || statements.Count == 0)
        {
            return;
        }

        var last = LastExecutable(statements, statements.Count - 1);
        if (last > 0 && IsTrailingExit(statements[last], tail))
        {
            last = LastExecutable(statements, last - 1);
        }

        if (last >= 0)
        {
            this.TailStatement(statements[last], tail);
        }
    }

    /// <summary>Local functions have their own tails. Their declarations do not run on the enclosing path.</summary>
    private static int LastExecutable(SyntaxList<StatementSyntax> statements, int index)
    {
        while (index >= 0 && statements[index] is LocalFunctionStatementSyntax)
        {
            index--;
        }

        return index;
    }

    private void TailStatement(StatementSyntax statement, Tail tail)
    {
        if (tail == Tail.None)
        {
            return;
        }

        switch (statement)
        {
            case IfStatementSyntax { Else: null } wrapping:
                this.TailIf(wrapping, tail);
                return;
            case BlockSyntax block:
                this.TailOfList(block.Statements, tail);
                return;
            case LockStatementSyntax locked:
                this.TailStatement(locked.Statement, tail);
                return;
            case UsingStatementSyntax scoped:
                this.TailStatement(scoped.Statement, tail);
                return;
            case FixedStatementSyntax pinned:
                this.TailStatement(pinned.Statement, tail);
                return;
            case CheckedStatementSyntax @checked:
                this.TailOfList(@checked.Block.Statements, tail);
                return;
            case UnsafeStatementSyntax @unsafe:
                this.TailOfList(@unsafe.Block.Statements, tail);
                return;
            case LabeledStatementSyntax labeled:
                this.TailStatement(labeled.Statement, tail);
                return;
            case TryStatementSyntax protectedRegion:
                this.TailOfTry(protectedRegion, tail);
                return;
        }
    }

    private void TailOfTry(TryStatementSyntax statement, Tail tail)
    {
        this.TailOfList(statement.Block.Statements, tail);
        foreach (var handler in statement.Catches)
        {
            this.TailOfList(handler.Block.Statements, tail);
        }
    }

    private void TailIf(IfStatementSyntax wrapping, Tail tail)
    {
        var end = tail == Tail.Loop ? "loop body" : "callable";
        if (wrapping.Statement is BlockSyntax { Statements.Count: var count } && count != 1)
        {
            this.TailIfWithStatements(wrapping, count, end);
            return;
        }

        var only = Sole(wrapping.Statement);
        if (only is null or IfStatementSyntax { Else: null } || !IsCompound(only.Kind()))
        {
            return;
        }

        this.Report(wrapping.IfKeyword, "tail-wrapping if around a nested " + Keyword(only) + " at the end of the " + end, TailFix);
    }

    private void TailIfWithStatements(IfStatementSyntax wrapping, int count, string end)
    {
        if (count == 0)
        {
            return;
        }

        var shape = "tail-wrapping if with " + count.ToString(CultureInfo.InvariantCulture) + " statements at the end of the " + end;
        this.Report(wrapping.IfKeyword, shape, TailFix);
    }

    private int For(ForStatementSyntax loop, int depth)
    {
        var deepest = this.Expression(loop.Declaration, depth, Within.None);
        foreach (var initializer in loop.Initializers)
        {
            deepest = Math.Max(deepest, this.Expression(initializer, depth, Within.None));
        }

        deepest = Math.Max(deepest, this.Expression(loop.Condition, depth, Within.None));
        foreach (var incrementor in loop.Incrementors)
        {
            deepest = Math.Max(deepest, this.Expression(incrementor, depth, Within.None));
        }

        deepest = Math.Max(deepest, this.Body(loop.Statement, depth + 1, Tail.Loop));
        return this.Counted(loop.ForKeyword, "for", depth + 1, deepest);
    }

    private int ForEach(CommonForEachStatementSyntax loop, int depth)
    {
        var deepest = Math.Max(
            this.Expression(loop.Expression, depth, Within.None),
            this.Body(loop.Statement, depth + 1, Tail.Loop));
        return this.Counted(loop.ForEachKeyword, "foreach", depth + 1, deepest);
    }

    private int While(WhileStatementSyntax loop, int depth)
    {
        var deepest = Math.Max(
            this.Expression(loop.Condition, depth, Within.None),
            this.Body(loop.Statement, depth + 1, Tail.Loop));
        return this.Counted(loop.WhileKeyword, "while", depth + 1, deepest);
    }

    private int Do(DoStatementSyntax loop, int depth)
    {
        var deepest = Math.Max(
            this.Expression(loop.Condition, depth, Within.None),
            this.Body(loop.Statement, depth + 1, Tail.Loop));
        return this.Counted(loop.DoKeyword, "do", depth + 1, deepest);
    }

    private int Switch(SwitchStatementSyntax statement, int depth)
    {
        var deepest = this.Expression(statement.Expression, depth, Within.None);
        foreach (var section in statement.Sections)
        {
            deepest = Math.Max(deepest, this.Section(section, depth + 1));
        }

        return this.Counted(statement.SwitchKeyword, "switch", depth + 1, deepest);
    }

    private int Section(SwitchSectionSyntax section, int level)
    {
        var deepest = level;
        foreach (var label in section.Labels)
        {
            deepest = Math.Max(deepest, this.Expression(label, level, Within.None));
        }

        foreach (var statement in section.Statements)
        {
            deepest = Math.Max(deepest, this.Body(statement, level, Tail.None));
        }

        return deepest;
    }

    private int Try(TryStatementSyntax statement, int depth)
    {
        var level = depth + 1;
        var deepest = this.Statements(statement.Block.Statements, level, Tail.None);
        foreach (var handler in statement.Catches)
        {
            deepest = Math.Max(deepest, this.Expression(handler.Filter, depth, Within.None));
            deepest = Math.Max(deepest, this.Statements(handler.Block.Statements, level, Tail.None));
        }

        if (statement.Finally is { } last)
        {
            deepest = Math.Max(deepest, this.Statements(last.Block.Statements, level, Tail.None));
        }

        return this.Counted(statement.TryKeyword, "try", level, deepest);
    }

    private int Lock(LockStatementSyntax statement, int depth)
    {
        var deepest = Math.Max(
            this.Expression(statement.Expression, depth, Within.None),
            this.Body(statement.Statement, depth + 1, Tail.None));
        return this.Counted(statement.LockKeyword, "lock", depth + 1, deepest);
    }

    private int Using(UsingStatementSyntax statement, int depth)
    {
        var deepest = depth;
        var innermost = statement;
        for (var link = statement; link is not null; link = link.Statement as UsingStatementSyntax)
        {
            deepest = Math.Max(deepest, this.Expression(link.Declaration, depth, Within.None));
            deepest = Math.Max(deepest, this.Expression(link.Expression, depth, Within.None));
            innermost = link;
        }

        deepest = Math.Max(deepest, this.Body(innermost.Statement, depth + 1, Tail.None));
        return this.Counted(statement.UsingKeyword, "using block", depth + 1, deepest);
    }

    private int Fixed(FixedStatementSyntax statement, int depth)
    {
        var deepest = depth;
        var innermost = statement;
        for (var link = statement; link is not null; link = link.Statement as FixedStatementSyntax)
        {
            deepest = Math.Max(deepest, this.Expression(link.Declaration, depth, Within.None));
            innermost = link;
        }

        deepest = Math.Max(deepest, this.Body(innermost.Statement, depth + 1, Tail.None));
        return this.Counted(statement.FixedKeyword, "fixed block", depth + 1, deepest);
    }

    /// <summary>Visits a <c>checked</c>, <c>unchecked</c> or <c>unsafe</c> block, or a bare block, which each add one level.</summary>
    private int Context(StatementSyntax statement, BlockSyntax block, int depth)
    {
        var first = statement.GetFirstToken();
        var shape = statement is BlockSyntax ? "block" : first.ValueText + " block";
        return this.Counted(first, shape, depth + 1, this.Statements(block.Statements, depth + 1, Tail.None));
    }

    private int LocalFunction(LocalFunctionStatementSyntax function, int depth)
    {
        if (function.Modifiers.Any(SyntaxKind.StaticKeyword))
        {
            this.Callable(function.Body, function.ExpressionBody, 0);
            return depth;
        }

        this.Closure(function, function.Modifiers);

        if (depth == 0)
        {
            return this.Callable(function.Body, function.ExpressionBody, 0);
        }

        var inner = this.Callable(function.Body, function.ExpressionBody, depth + 1);
        return this.Counted(function.Identifier, "local function", depth + 1, inner);
    }

    private int Expression(SyntaxNode? node, int depth, Within within)
    {
        if (node is null or NameSyntax or PredefinedTypeSyntax or LiteralExpressionSyntax)
        {
            return depth;
        }

        switch (node)
        {
            case AnonymousFunctionExpressionSyntax lambda:
                return this.Lambda(lambda, depth, counted: depth > 0);
            case InvocationExpressionSyntax invocation:
                return this.Invocation(invocation, depth, within);
            case ConditionalExpressionSyntax conditional:
                return this.Conditional(conditional, depth, within);
            case SwitchExpressionSyntax selection:
                return this.SwitchExpression(selection, depth, within);
            case QueryExpressionSyntax query:
                return this.Query(query, depth);
            case BinaryExpressionSyntax binary:
                return this.Binary(binary, depth, within);
            default:
                return this.Descend(node, depth, within);
        }
    }

    private int Descend(SyntaxNode node, int depth, Within within)
    {
        var deepest = depth;
        foreach (var child in node.ChildNodesAndTokens())
        {
            deepest = Math.Max(deepest, this.Expression(child.AsNode(), depth, within));
        }

        return deepest;
    }

    /// <summary>Walks the left spine of a chain of binary operators in a loop, so a long concatenation cannot exhaust the stack.</summary>
    private int Binary(BinaryExpressionSyntax binary, int depth, Within within)
    {
        var deepest = depth;
        ExpressionSyntax current = binary;
        while (current is BinaryExpressionSyntax spine)
        {
            deepest = Math.Max(deepest, this.Expression(spine.Right, depth, within));
            current = spine.Left;
        }

        return Math.Max(deepest, this.Expression(current, depth, within));
    }

    private int Query(QueryExpressionSyntax query, int depth)
    {
        this.Closure(query, default);
        return this.Counted(query.FromClause.FromKeyword, QueryShape, depth + 1, this.Descend(query, depth + 1, Within.None));
    }

    /// <summary>Runs the hot-path closure guard on a lambda, a local function or a query that is not static.</summary>
    private void Closure(SyntaxNode closure, SyntaxTokenList modifiers)
    {
        if (!this.hotPath || modifiers.Any(SyntaxKind.StaticKeyword))
        {
            return;
        }

        ZeroArrowClosureGuard.Check(this.context, closure, this.reporter);
    }

    private int Lambda(AnonymousFunctionExpressionSyntax lambda, int depth, bool counted)
    {
        this.Closure(lambda, lambda.Modifiers);
        var level = counted ? depth + 1 : depth;
        var inner = lambda.Block is { } block
            ? this.Statements(block.Statements, level, Tail.Callable)
            : this.Expression(lambda.ExpressionBody, level, Within.None);
        if (!counted)
        {
            return inner;
        }

        return lambda is LambdaExpressionSyntax arrow
            ? this.Counted(arrow.ArrowToken, "lambda", level, inner)
            : this.Counted(lambda.GetFirstToken(), "anonymous method", level, inner);
    }

    private int Invocation(InvocationExpressionSyntax invocation, int depth, Within within)
    {
        var name = CalledName(invocation);
        if (!this.IsLinqIteration(invocation, name))
        {
            return this.Descend(invocation, depth, within);
        }

        var deepest = this.Expression(invocation.Expression, depth, within);
        foreach (var argument in invocation.ArgumentList.Arguments)
        {
            deepest = Math.Max(deepest, this.LinqArgument(Unwrap(argument.Expression), depth + 1, within));
        }

        return this.Counted(name, LinqShape, depth + 1, deepest);
    }

    private int LinqArgument(ExpressionSyntax argument, int level, Within within) =>
        argument is AnonymousFunctionExpressionSyntax lambda
            ? this.Lambda(lambda, level, counted: false)
            : this.Expression(argument, level, within);

    private bool IsLinqIteration(InvocationExpressionSyntax invocation, SyntaxToken name)
    {
        if (name.RawKind == 0 || !LinqNames.Contains(name.ValueText) || !TakesLambda(invocation))
        {
            return false;
        }

        var info = this.context.SemanticModel.GetSymbolInfo(invocation, this.context.CancellationToken);
        if (info.Symbol is not null)
        {
            return IsSequenceOperator(info.Symbol);
        }

        return info.CandidateSymbols.IsEmpty || AnySequenceOperator(info);
    }

    private int Conditional(ConditionalExpressionSyntax conditional, int depth, Within within)
    {
        if ((within & Within.Conditional) == 0)
        {
            return this.Descend(conditional, depth, within | Within.Conditional);
        }

        var inner = this.Descend(conditional, depth + 1, within);
        return this.Counted(conditional.QuestionToken, NestedConditionalShape, depth + 1, inner);
    }

    private int SwitchExpression(SwitchExpressionSyntax selection, int depth, Within within)
    {
        var counted = (within & Within.Arm) != 0;
        var level = counted ? depth + 1 : depth;
        var deepest = this.Expression(selection.GoverningExpression, depth, within);
        foreach (var arm in selection.Arms)
        {
            deepest = Math.Max(deepest, this.Descend(arm, level, within | Within.Arm));
        }

        return counted ? this.Counted(selection.SwitchKeyword, NestedSwitchShape, level, deepest) : deepest;
    }
}
