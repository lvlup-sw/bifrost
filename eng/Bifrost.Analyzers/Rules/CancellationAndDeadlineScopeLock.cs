// =============================================================================
// <copyright file="CancellationAndDeadlineScopeLock.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Threading;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// Clause (b) of BFI023: the deadline lock. A token of a <c>Bifrost.Concurrency.DeadlineScope</c> that has a deadline
/// may be read only where a timeout is translated, so the cancellation of an expired deadline never leaves a method
/// as the cancellation of its caller (the <c>McpToolSource</c> defect).
/// </summary>
/// <remarks>
/// <para>
/// <b>The check.</b> Each read of <c>holder.Token</c> must be lexically inside the block of a <c>try</c> that has a
/// <c>catch</c> clause which (1) catches cancellation and (2) calls <c>holder.Translate(...)</c> on the same holder
/// and uses the result. A clause catches cancellation when its type is exactly <c>OperationCanceledException</c>, with
/// or without a <c>when</c> filter, or when its type is a base of it (or the clause has no type) and its <c>when</c>
/// filter names <c>OperationCanceledException</c>. A derived type such as <c>TaskCanceledException</c> does not count,
/// because it does not catch every cancellation. A <c>Translate</c> call that stands alone as a statement, or whose
/// result goes to a discard, does not count. A bounded cleanup may handle just the timeout by testing the
/// translated exception in the filter. Other cancellations still propagate to the caller.
/// The token, a callback that reads it, or a pending task given the token must not be returned
/// directly from this block. Such work can outlive the catch and the scope that owns the timer.
/// </para>
/// <para>
/// <b>The holders.</b> The plan names a local declared from <c>DeadlineScope.Start</c>. The rule reads this in the
/// strict way, so a pass through a helper does not open the lock: the holder is any local, parameter, field or
/// property of the type. A holder is exempt only when it cannot have a deadline: a local or a field that is declared
/// with <c>DeadlineScope.Link(...)</c> or <c>default</c> (a conditional of these counts), or with no initializer. The
/// last case is safe because the rule also reports each assignment to a <c>DeadlineScope</c> whose value is not
/// <c>Link(...)</c> or <c>default</c>; so the result of <c>Start</c> can only begin its life in a declaration, where
/// the lock sees it. A parameter and a property have an unknown origin and are always locked. A <c>Token</c> read on
/// any other expression, such as the result of a call, is reported, because no holder can translate for it.
/// </para>
/// <para>
/// <b>The exemption.</b> Only code inside <c>DeadlineScope</c> itself is exempt; this is how
/// <c>DeadlineScope.ExecuteAsync</c>, which translates without a call of <c>Translate</c>, is legal. The owners of the
/// scope file do not open the lock.
/// </para>
/// </remarks>
internal sealed class CancellationAndDeadlineScopeLock
{
    private const string ScopeName = "Bifrost.Concurrency.DeadlineScope";
    private const string ScopeSimpleName = "DeadlineScope";
    private const string TokenName = "Token";
    private const string TranslateName = "Translate";
    private const string LinkName = "Link";
    private const string CutoffName = "Cutoff";
    private const string ArmName = "Arm";
    private const string CanceledSimpleName = "OperationCanceledException";

    private readonly BfiSymbolCache symbols;
    private readonly ImmutableArray<INamedTypeSymbol> scopes;
    private readonly INamedTypeSymbol? canceled;
    private readonly string entryPoint;
    private readonly RuleReporter reporter;

    /// <summary>Initializes a new instance of the <see cref="CancellationAndDeadlineScopeLock"/> class.</summary>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="canceled"><c>System.OperationCanceledException</c>.</param>
    /// <param name="entryPoint">The permitted alternative.</param>
    /// <param name="reporter">The reporter.</param>
    public CancellationAndDeadlineScopeLock(BfiSymbolCache symbols, INamedTypeSymbol? canceled, string entryPoint, RuleReporter reporter)
    {
        this.symbols = symbols;
        this.scopes = symbols.GetTypesByMetadataName(ScopeName);
        this.canceled = canceled;
        this.entryPoint = entryPoint;
        this.reporter = reporter;
    }

    /// <summary>
    /// Gets a value indicating whether the compilation sees the scope type. A source-shared type has one declaration
    /// in each assembly that compiles it, so the lock keeps every declaration and compares symbols, not one lookup.
    /// </summary>
    public bool IsActive => !this.scopes.IsEmpty && this.canceled is not null;

    /// <summary>Tells whether a method is <c>DeadlineScope.Cutoff.Arm</c>, which starts a timer on an untranslated token.</summary>
    /// <param name="method">The method in use.</param>
    /// <returns><see langword="true"/> for the arming method of the cutoff.</returns>
    public bool IsCutoffArm(IMethodSymbol method) =>
        method is { Name: ArmName, ContainingType.Name: CutoffName } && this.IsScope(method.ContainingType.ContainingType);

    /// <summary>Checks one property reference: a read of <c>Token</c> on a scope.</summary>
    /// <param name="context">The operation context of an <see cref="IPropertyReferenceOperation"/>.</param>
    public void CheckTokenRead(OperationAnalysisContext context)
    {
        var reference = (IPropertyReferenceOperation)context.Operation;
        var property = reference.Property;
        if (property.Name != TokenName || !this.IsScope(property.ContainingType) || this.IsInsideScope(context.ContainingSymbol))
        {
            return;
        }

        var holder = Holder(reference.Instance);
        if (holder is null)
        {
            this.Report(context, "DeadlineScope.Token of a scope that no local, parameter or field holds");
            return;
        }

        if (reference.SemanticModel is not { } model
            || this.IsInert(holder, model, context.CancellationToken))
        {
            return;
        }

        if (this.LeavesAttempt(reference))
        {
            this.Report(context, holder.Name + ".Token returned directly or captured by deferred work outside the translating catch");
            return;
        }

        if (this.IsCovered(reference.Syntax, holder, model, context.CancellationToken))
        {
            return;
        }

        this.Report(context, holder.Name + ".Token outside a try whose catch (OperationCanceledException) calls " + holder.Name + ".Translate");
    }

    /// <summary>Checks one simple assignment: a scope may be assigned only <c>Link(...)</c> or <c>default</c>.</summary>
    /// <param name="context">The operation context of an <see cref="ISimpleAssignmentOperation"/>.</param>
    public void CheckAssignment(OperationAnalysisContext context)
    {
        var assignment = (ISimpleAssignmentOperation)context.Operation;
        if (this.scopes.IsEmpty || !this.IsScope(assignment.Target.Type as INamedTypeSymbol) || this.IsInsideScope(context.ContainingSymbol))
        {
            return;
        }

        var value = RoslynUnwrap.AllConversions(assignment.Value);
        if (value is IDefaultValueOperation
            || (value?.Syntax is ExpressionSyntax syntax && assignment.SemanticModel is { } model && this.IsInertExpression(syntax, model, context.CancellationToken)))
        {
            return;
        }

        this.Report(context, "assignment of a DeadlineScope that is not DeadlineScope.Link(...) or default");
    }

    private static ISymbol? Holder(IOperation? instance) =>
        RoslynUnwrap.AllConversions(instance) switch
        {
            ILocalReferenceOperation local => local.Local,
            IParameterReferenceOperation parameter => parameter.Parameter,
            IFieldReferenceOperation field => field.Field,
            IPropertyReferenceOperation property => property.Property,
            _ => null,
        };

    private static string? RightmostName(ExpressionSyntax expression) =>
        expression switch
        {
            IdentifierNameSyntax identifier => identifier.Identifier.ValueText,
            MemberAccessExpressionSyntax access => access.Name.Identifier.ValueText,
            AliasQualifiedNameSyntax alias => alias.Name.Identifier.ValueText,
            _ => null,
        };

    private static bool NamesCancellation(CatchFilterClauseSyntax? filter)
    {
        if (filter is null)
        {
            return false;
        }

        foreach (var node in filter.FilterExpression.DescendantNodesAndSelf())
        {
            if (node is IdentifierNameSyntax { Identifier.ValueText: CanceledSimpleName })
            {
                return true;
            }
        }

        return false;
    }

    private static bool UsesResult(InvocationExpressionSyntax call) =>
        RoslynUnwrap.OutwardTransparentRoot(call).Parent is not (ExpressionStatementSyntax
            or AssignmentExpressionSyntax { Left: IdentifierNameSyntax { Identifier.ValueText: "_" } });

    private void Report(OperationAnalysisContext context, string text) =>
        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.CancellationAndDeadlineScope,
            context.Operation.Syntax.GetLocation(),
            text,
            CancellationAndDeadlineScopeRule.Place(context.ContainingSymbol),
            this.entryPoint);

    private bool IsScope(INamedTypeSymbol? type)
    {
        if (type is null)
        {
            return false;
        }

        foreach (var scope in this.scopes)
        {
            if (SymbolEqualityComparer.Default.Equals(scope, type))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsInsideScope(ISymbol? containing)
    {
        for (var type = containing as INamedTypeSymbol ?? containing?.ContainingType; type is not null; type = type.ContainingType)
        {
            if (this.IsScope(type))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsInert(ISymbol holder, SemanticModel model, CancellationToken cancellationToken)
    {
        if (holder is not (ILocalSymbol or IFieldSymbol) || holder.DeclaringSyntaxReferences.IsEmpty)
        {
            return false;
        }

        foreach (var reference in holder.DeclaringSyntaxReferences)
        {
            if (reference.GetSyntax(cancellationToken) is not VariableDeclaratorSyntax declarator)
            {
                return false;
            }

            if (declarator.Initializer is { } initializer && !this.IsInertExpression(initializer.Value, model, cancellationToken))
            {
                return false;
            }
        }

        return true;
    }

    private bool IsInertExpression(ExpressionSyntax expression, SemanticModel model, CancellationToken cancellationToken)
    {
        var inner = RoslynUnwrap.TransparentSyntax(expression);
        if (inner is ConditionalExpressionSyntax choice)
        {
            return this.IsInertExpression(choice.WhenTrue, model, cancellationToken) && this.IsInertExpression(choice.WhenFalse, model, cancellationToken);
        }

        if (inner is DefaultExpressionSyntax || (inner is LiteralExpressionSyntax literal && literal.IsKind(SyntaxKind.DefaultLiteralExpression)))
        {
            return true;
        }

        return inner is InvocationExpressionSyntax call && this.IsLinkCall(call, model, cancellationToken);
    }

    /// <summary>
    /// Tells whether a call is <c>DeadlineScope.Link(...)</c>. The shape is read from the syntax, so a declaration in
    /// another file of a partial type needs no second semantic model; in the file of the read the symbol confirms it.
    /// </summary>
    private bool IsLinkCall(InvocationExpressionSyntax call, SemanticModel model, CancellationToken cancellationToken)
    {
        if (call.Expression is not MemberAccessExpressionSyntax { Name.Identifier.ValueText: LinkName } access
            || RightmostName(access.Expression) != ScopeSimpleName)
        {
            return false;
        }

        if (!ReferenceEquals(call.SyntaxTree, model.SyntaxTree))
        {
            return true;
        }

        return model.GetSymbolInfo(call, cancellationToken).Symbol is IMethodSymbol method && this.IsScope(method.ContainingType);
    }

    /// <summary>
    /// A return inside an inline callback belongs to that callback. Only the enclosing return
    /// leaves the try. A caller can create a callback and await it under the same catch.
    /// </summary>
    private bool LeavesAttempt(IPropertyReferenceOperation read)
    {
        IOperation? result = null;
        for (var current = read.Parent; current is not null and not ITryOperation; current = current.Parent)
        {
            result = current switch
            {
                IReturnOperation exit => RoslynUnwrap.AllConversions(exit.ReturnedValue),
                IAnonymousFunctionOperation or ILocalFunctionOperation => null,
                _ => result,
            };
        }

        return result is not null
            && (SymbolEqualityComparer.Default.Equals(result.Type, read.Type)
                || result.Type?.TypeKind == TypeKind.Delegate
                || (read.Parent is IArgumentOperation && this.symbols.IsTask(result.Type)));
    }

    private bool IsCovered(SyntaxNode read, ISymbol holder, SemanticModel model, CancellationToken cancellationToken)
    {
        for (var current = read.Parent; current is not null && current is not MemberDeclarationSyntax; current = current.Parent)
        {
            if (current is TryStatementSyntax attempt
                && attempt.Block.Span.Contains(read.Span)
                && this.Translates(attempt, holder, model, cancellationToken))
            {
                return true;
            }
        }

        return false;
    }

    private bool Translates(TryStatementSyntax attempt, ISymbol holder, SemanticModel model, CancellationToken cancellationToken)
    {
        foreach (var clause in attempt.Catches)
        {
            if (this.CatchesCancellation(clause, model, cancellationToken) && this.CallsTranslate(clause, holder, model, cancellationToken))
            {
                return true;
            }
        }

        return false;
    }

    private bool CatchesCancellation(CatchClauseSyntax clause, SemanticModel model, CancellationToken cancellationToken)
    {
        if (clause.Declaration is null)
        {
            return NamesCancellation(clause.Filter);
        }

        var caught = model.GetTypeInfo(clause.Declaration.Type, cancellationToken).Type;
        if (SymbolEqualityComparer.Default.Equals(caught, this.canceled))
        {
            return true;
        }

        return this.IsBaseOfCancellation(caught) && NamesCancellation(clause.Filter);
    }

    private bool IsBaseOfCancellation(ITypeSymbol? caught)
    {
        for (var type = this.canceled?.BaseType; type is not null; type = type.BaseType)
        {
            if (SymbolEqualityComparer.Default.Equals(type, caught))
            {
                return true;
            }
        }

        return false;
    }

    private bool CallsTranslate(CatchClauseSyntax clause, ISymbol holder, SemanticModel model, CancellationToken cancellationToken)
    {
        if (clause.Declaration is null || model.GetDeclaredSymbol(clause.Declaration, cancellationToken) is not { } caught)
        {
            return false;
        }

        if (clause.Filter is { } filter
            && model.GetOperation(filter.FilterExpression, cancellationToken) is IIsTypeOperation test
            && test.TypeOperand is INamedTypeSymbol timeout && TypeNames.FullName(timeout) == "System.TimeoutException"
            && this.TranslatesCaught(RoslynUnwrap.AllConversions(test.ValueOperand), holder, caught))
        {
            return true;
        }

        foreach (var node in clause.Block.DescendantNodes(static n => n is not (AnonymousFunctionExpressionSyntax or LocalFunctionStatementSyntax or CatchClauseSyntax)))
        {
            if (node is InvocationExpressionSyntax { Expression: MemberAccessExpressionSyntax { Name.Identifier.ValueText: TranslateName } } call
                && UsesResult(call)
                && this.TranslatesCaught(model.GetOperation(call, cancellationToken), holder, caught))
            {
                return true;
            }
        }

        return false;
    }

    private bool TranslatesCaught(IOperation? operation, ISymbol holder, ISymbol caught)
    {
        if (operation is not IInvocationOperation { TargetMethod.Name: TranslateName } call
            || !this.IsScope(call.TargetMethod.ContainingType)
            || !SymbolEqualityComparer.Default.Equals(Holder(call.Instance), holder))
        {
            return false;
        }

        foreach (var argument in call.Arguments)
        {
            if (argument.Parameter?.Ordinal == 0 && SymbolEqualityComparer.Default.Equals(Holder(argument.Value), caught))
            {
                return true;
            }
        }

        return false;
    }
}
