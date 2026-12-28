// =============================================================================
// <copyright file="CancellationAndDeadlineScopeTaskStores.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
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
/// The tightened BFI008 (U-18) that BFI023 carries: a task that nothing awaits may not be parked in a field or in a
/// collection outside the lifecycle owner, because a parked task has no owner that cancels it, awaits it and observes
/// its failure. The diagnostics carry the id of BFI008. The owners are the <c>taskOwners</c> list of the BFI023 scope.
/// </summary>
/// <remarks>
/// <para>
/// <b>An unawaited task</b> is the result of a call whose type is <c>Task</c>, <c>Task&lt;T&gt;</c>, <c>ValueTask</c>
/// or <c>ValueTask&lt;T&gt;</c>, seen through conversions, parentheses, the arms of <c>?:</c> and <c>??</c>, and one or
/// more locals that are declared from such a call. The completed-task factories <c>Task.From*</c> and
/// <c>ValueTask.From*</c> are not such a call. <c>Task.WhenAll(...)</c>, <c>ContinueWith</c> and <c>AsTask()</c> are.
/// </para>
/// <para>
/// <b>A store</b> is an assignment (<c>=</c> or <c>??=</c>) to a field or a property, also in an object initializer;
/// a field or property initializer; an assignment to an array element or through an indexer; an instance call with
/// the task as an argument on a receiver that is an array, implements <c>IEnumerable</c> or is a
/// <c>ChannelWriter&lt;T&gt;</c> (so <c>Add</c>, <c>TryAdd</c>, <c>Enqueue</c>, <c>TryWrite</c> and a collection
/// initializer all count); and an array creation or a collection expression with the task as an element, which
/// includes the array that the compiler builds for a <c>params</c> parameter.
/// </para>
/// <para>
/// <b>Decision: a local collection that the same member awaits stays legal.</b> A store into a collection is not
/// reported when the collection is a local of the member, or is created directly as an argument, and the member
/// observes the result of <c>Task.WhenAll</c>, <c>Task.WhenAny</c> or <c>Task.WhenEach</c> by awaiting it,
/// returning it or iterating it asynchronously. The local must not escape. A
/// local escapes when it is used in any way other than as the receiver of a member or an element access, as the
/// source of a <c>foreach</c>, as the target of an assignment, in a null test, or inside the arguments of one of the
/// three combinators; so a <c>return</c>, an assignment to a field and a pass to another method each make the store a
/// violation. A field is never legal, whether or not the member awaits it.
/// </para>
/// <para>
/// A task that reaches a field through a constructor parameter is not seen: the rule follows locals, not calls.
/// </para>
/// </remarks>
internal sealed class CancellationAndDeadlineScopeTaskStores
{
    private const string WriterName = "System.Threading.Channels.ChannelWriter`1";
    private const string EntryPoint = "TrackedLoopOwner.StartLoop, or a local collection that the same member passes to Task.WhenAll";

    private readonly BfiSymbolCache symbols;
    private readonly INamedTypeSymbol? writer;
    private readonly HashSet<string> owners;
    private readonly RuleReporter reporter;

    /// <summary>Initializes a new instance of the <see cref="CancellationAndDeadlineScopeTaskStores"/> class.</summary>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="owners">The fully qualified metadata names of the task owners.</param>
    /// <param name="reporter">The reporter.</param>
    public CancellationAndDeadlineScopeTaskStores(BfiSymbolCache symbols, HashSet<string> owners, RuleReporter reporter)
    {
        this.symbols = symbols;
        this.writer = symbols.Type(WriterName);
        this.owners = owners;
        this.reporter = reporter;
    }

    private enum Use
    {
        Neutral,
        Awaited,
        Escapes,
    }

    /// <summary>Checks an assignment whose value is an unawaited task.</summary>
    /// <param name="context">The operation context of an <see cref="IAssignmentOperation"/>.</param>
    public void CheckAssignment(OperationAnalysisContext context)
    {
        var assignment = (IAssignmentOperation)context.Operation;
        if (!this.IsUnawaited(assignment.Value, context.CancellationToken))
        {
            return;
        }

        var store = assignment.Target switch
        {
            IFieldReferenceOperation field => "field " + field.Field.Name,
            IPropertyReferenceOperation { Property.IsIndexer: false } property => "property " + property.Property.Name,
            IPropertyReferenceOperation indexer => this.CollectionStore(indexer.Instance, context.CancellationToken),
            IArrayElementReferenceOperation element => this.CollectionStore(element.ArrayReference, context.CancellationToken),
            _ => null,
        };
        this.Report(context, store);
    }

    /// <summary>Checks a field or property initializer whose value is an unawaited task.</summary>
    /// <param name="context">The operation context of an <see cref="ISymbolInitializerOperation"/>.</param>
    public void CheckInitializer(OperationAnalysisContext context)
    {
        var initializer = (ISymbolInitializerOperation)context.Operation;
        if (!this.IsUnawaited(initializer.Value, context.CancellationToken))
        {
            return;
        }

        this.Report(context, "the initializer of " + (context.ContainingSymbol?.Name ?? "a member"));
    }

    /// <summary>Checks an instance call that hands an unawaited task to a collection.</summary>
    /// <param name="context">The operation context.</param>
    /// <param name="invocation">The call.</param>
    public void CheckCall(OperationAnalysisContext context, IInvocationOperation invocation)
    {
        if (invocation.Instance is not { } receiver
            || !this.HasTaskArgument(invocation.Arguments)
            || !this.IsCollection(receiver.Type)
            || !this.HasUnawaitedArgument(invocation.Arguments, context.CancellationToken))
        {
            return;
        }

        this.Report(context, this.CollectionStore(receiver, context.CancellationToken));
    }

    /// <summary>Checks an array creation or a collection expression that has an unawaited task as an element.</summary>
    /// <param name="context">The operation context.</param>
    public void CheckElements(OperationAnalysisContext context)
    {
        var elements = context.Operation switch
        {
            IArrayCreationOperation { Initializer: { } initializer } => initializer.ElementValues,
            ICollectionExpressionOperation expression => expression.Elements,
            _ => ImmutableArray<IOperation>.Empty,
        };
        if (!this.HasUnawaited(elements, context.CancellationToken))
        {
            return;
        }

        this.Report(context, this.CreationStore(context.Operation, context.CancellationToken));
    }

    private static IOperation? InitializedCreation(IOperation implicitReceiver)
    {
        for (var current = implicitReceiver.Parent; current is not null; current = current.Parent)
        {
            if (current is IObjectOrCollectionInitializerOperation initializer)
            {
                return initializer.Parent as IObjectCreationOperation;
            }
        }

        return null;
    }

    private static string Describe(IOperation? holder) =>
        holder switch
        {
            IFieldReferenceOperation field => "collection field " + field.Field.Name,
            IPropertyReferenceOperation property => "collection property " + property.Property.Name,
            IParameterReferenceOperation parameter => "collection parameter " + parameter.Parameter.Name,
            _ => "a collection that is not a local of the member",
        };

    private static string LocalStore(ILocalSymbol local) =>
        "local collection " + local.Name + ", which escapes the member or is not passed to Task.WhenAll";

    private static Use ShapeOfUse(SyntaxNode top) =>
        top.Parent switch
        {
            MemberAccessExpressionSyntax access when access.Expression == top => Use.Neutral,
            ConditionalAccessExpressionSyntax access when access.Expression == top => Use.Neutral,
            ElementAccessExpressionSyntax access when access.Expression == top => Use.Neutral,
            ForEachStatementSyntax loop when loop.Expression == top => Use.Neutral,
            AssignmentExpressionSyntax assignment when assignment.Left == top => Use.Neutral,
            IsPatternExpressionSyntax => Use.Neutral,
            BinaryExpressionSyntax test when test.IsKind(SyntaxKind.EqualsExpression) || test.IsKind(SyntaxKind.NotEqualsExpression) => Use.Neutral,
            _ => Use.Escapes,
        };

    private void Report(OperationAnalysisContext context, string? store)
    {
        if (store is null || TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
        {
            return;
        }

        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.DetachedLaunch,
            context.Operation.Syntax.GetLocation(),
            "unawaited Task stored in " + store,
            CancellationAndDeadlineScopeRule.Place(context.ContainingSymbol),
            EntryPoint);
    }

    private bool IsCompletedFactory(IMethodSymbol method) =>
        method.IsStatic
        && method.Name.StartsWith("From", System.StringComparison.Ordinal)
        && (BfiSymbolCache.IsOriginal(method.ContainingType, this.symbols.Task) || BfiSymbolCache.IsOriginal(method.ContainingType, this.symbols.ValueTask));

    private bool IsCombinator(IMethodSymbol method) =>
        method.IsStatic
        && method.Name is ("WhenAll" or "WhenAny" or "WhenEach")
        && BfiSymbolCache.IsOriginal(method.ContainingType, this.symbols.Task);

    private bool IsUnawaited(IOperation? value, CancellationToken cancellationToken) =>
        RoslynUnwrap.AllConversions(value) switch
        {
            IInvocationOperation call => this.symbols.IsTask(call.Type) && !this.IsCompletedFactory(call.TargetMethod),
            IConditionalOperation choice => this.IsUnawaited(choice.WhenTrue, cancellationToken) || this.IsUnawaited(choice.WhenFalse, cancellationToken),
            ICoalesceOperation either => this.IsUnawaited(either.Value, cancellationToken) || this.IsUnawaited(either.WhenNull, cancellationToken),
            ILocalReferenceOperation alias => this.IsUnawaitedAlias(alias, cancellationToken),
            _ => false,
        };

    private bool IsUnawaitedAlias(ILocalReferenceOperation alias, CancellationToken cancellationToken)
    {
        if (!this.symbols.IsTask(alias.Type)
            || alias.SemanticModel is not { } model
            || !RoslynSymbols.TryGetFirstSyntax<VariableDeclaratorSyntax>(alias.Local, cancellationToken, out var declarator)
            || declarator.Initializer is not { } initializer)
        {
            return false;
        }

        return this.IsUnawaited(model.GetOperation(initializer.Value, cancellationToken), cancellationToken);
    }

    private bool HasTaskArgument(ImmutableArray<IArgumentOperation> arguments)
    {
        foreach (var argument in arguments)
        {
            if (this.symbols.IsTask(RoslynUnwrap.AllConversions(argument.Value)?.Type))
            {
                return true;
            }
        }

        return false;
    }

    private bool HasUnawaitedArgument(ImmutableArray<IArgumentOperation> arguments, CancellationToken cancellationToken)
    {
        foreach (var argument in arguments)
        {
            if (this.IsUnawaited(argument.Value, cancellationToken))
            {
                return true;
            }
        }

        return false;
    }

    private bool HasUnawaited(ImmutableArray<IOperation> elements, CancellationToken cancellationToken)
    {
        foreach (var element in elements)
        {
            if (this.IsUnawaited(element, cancellationToken))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsCollection(ITypeSymbol? type)
    {
        if (type is null || type.SpecialType == SpecialType.System_String)
        {
            return false;
        }

        if (type.TypeKind == TypeKind.Array || type.SpecialType == SpecialType.System_Collections_IEnumerable)
        {
            return true;
        }

        foreach (var contract in type.AllInterfaces)
        {
            if (contract.SpecialType == SpecialType.System_Collections_IEnumerable)
            {
                return true;
            }
        }

        return this.IsWriter(type);
    }

    private bool IsWriter(ITypeSymbol type)
    {
        for (var current = type as INamedTypeSymbol; current is not null; current = current.BaseType)
        {
            if (BfiSymbolCache.IsOriginal(current, this.writer))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Names the collection that a store fills, or returns <see langword="null"/> when the store is legal.</summary>
    private string? CollectionStore(IOperation? collection, CancellationToken cancellationToken)
    {
        var holder = RoslynUnwrap.AllConversions(collection);
        if (holder is ILocalReferenceOperation local)
        {
            return this.IsAwaitedLocal(local.Local, local.SemanticModel, cancellationToken) ? null : LocalStore(local.Local);
        }

        if (holder is IInstanceReferenceOperation { ReferenceKind: InstanceReferenceKind.ImplicitReceiver })
        {
            return this.CreationStore(InitializedCreation(holder), cancellationToken);
        }

        return Describe(holder);
    }

    /// <summary>Names the new collection that holds a task, or returns <see langword="null"/> when the member awaits it.</summary>
    private string? CreationStore(IOperation? creation, CancellationToken cancellationToken)
    {
        if (creation is null)
        {
            return "a collection that a member initializer fills";
        }

        var consumer = RoslynUnwrap.FirstConsumingParent(creation, includeExplicitConversions: true);
        if (consumer is IArgumentOperation { Parent: IInvocationOperation call } && this.IsCombinator(call.TargetMethod)
            && (this.IsObserved(call, cancellationToken) || IsReportedFieldStore(call)))
        {
            return null;
        }

        if (consumer is IVariableInitializerOperation { Parent: IVariableDeclaratorOperation declarator })
        {
            return this.IsAwaitedLocal(declarator.Symbol, creation.SemanticModel, cancellationToken) ? null : LocalStore(declarator.Symbol);
        }

        return "a new collection that is not passed to Task.WhenAll";
    }

    private bool IsAwaitedLocal(ILocalSymbol local, SemanticModel? model, CancellationToken cancellationToken)
    {
        if (model is null || !RoslynSymbols.TryGetFirstSyntax<SyntaxNode>(local, cancellationToken, out var declaration))
        {
            return false;
        }

        var awaited = false;
        foreach (var node in CancellationAndDeadlineScopeRule.MemberRoot(declaration).DescendantNodes())
        {
            if (node is not IdentifierNameSyntax name
                || name.Identifier.ValueText != local.Name
                || !SymbolEqualityComparer.Default.Equals(model.GetSymbolInfo(name, cancellationToken).Symbol, local))
            {
                continue;
            }

            var use = this.UseOf(name, model, cancellationToken);
            if (use == Use.Escapes || LocalValues.IsDeferred(name, declaration))
            {
                return false;
            }

            awaited |= use == Use.Awaited;
        }

        return awaited;
    }

    private Use UseOf(IdentifierNameSyntax name, SemanticModel model, CancellationToken cancellationToken)
    {
        for (SyntaxNode? current = name.Parent; current is not null and not StatementSyntax; current = current.Parent)
        {
            if (current is ArgumentSyntax { Parent: ArgumentListSyntax { Parent: InvocationExpressionSyntax call } }
                && this.IsCombinatorCall(call, model, cancellationToken))
            {
                return Use.Awaited;
            }
        }

        return ShapeOfUse(RoslynUnwrap.OutwardTransparentRoot(name));
    }

    private bool IsCombinatorCall(InvocationExpressionSyntax call, SemanticModel model, CancellationToken cancellationToken) =>
        model.GetOperation(call, cancellationToken) is IInvocationOperation invocation
        && this.IsCombinator(invocation.TargetMethod)
        && this.IsObserved(invocation, cancellationToken);

    /// <summary>The assignment and initializer actions already report the combined task at these sites.</summary>
    private static bool IsReportedFieldStore(IOperation call) =>
        RoslynUnwrap.FirstConsumingParent(call) is IFieldInitializerOperation or IPropertyInitializerOperation
            or IAssignmentOperation { Target: IFieldReferenceOperation or IPropertyReferenceOperation { Property.IsIndexer: false } };

    /// <summary>Follow the result through task adapters and local bindings, never through an arbitrary use of a task.</summary>
    private bool IsObserved(IOperation value, CancellationToken cancellationToken, int depth = 0)
    {
        if (depth >= 8)
        {
            return false;
        }

        var consumer = RoslynUnwrap.FirstConsumingParent(value, includeExplicitConversions: true, includeUserDefined: false);
        return consumer switch
        {
            IAwaitOperation or IReturnOperation or IForEachLoopOperation { IsAsynchronous: true } => true,
            IConditionalOperation or ICoalesceOperation => this.IsObserved(consumer, cancellationToken, depth + 1),
            IInvocationOperation { TargetMethod.Name: "ConfigureAwait" or "WaitAsync" or "WithCancellation" } adapter =>
                this.IsObserved(adapter, cancellationToken, depth + 1),
            IArgumentOperation { Parent: IObjectCreationOperation wrapper } when this.symbols.IsTask(wrapper.Type) =>
                this.IsObserved(wrapper, cancellationToken, depth + 1),
            IArgumentOperation { Parent: IInvocationOperation call } argument =>
                this.ForwardsResult(call, argument, cancellationToken, depth),
            IVariableInitializerOperation { Parent: IVariableDeclaratorOperation local } =>
                this.ObservedUse(local.Symbol, local, cancellationToken, depth),
            ISimpleAssignmentOperation { Target: ILocalReferenceOperation binding } assignment =>
                this.ObservedUse(binding.Local, assignment, cancellationToken, depth),
            _ => false,
        };
    }

    private bool ForwardsResult(IInvocationOperation call, IArgumentOperation argument, CancellationToken cancellationToken, int depth)
    {
        if (!this.IsObserved(call, cancellationToken, depth + 1))
        {
            return false;
        }

        if (this.IsCombinator(call.TargetMethod) || call.TargetMethod.Name is "ConfigureAwait" or "WithCancellation")
        {
            return true;
        }

        if (argument.Parameter is not { } parameter || call.SemanticModel is not { } model
            || !RoslynSymbols.TryGetFirstSyntax<MethodDeclarationSyntax>(call.TargetMethod, cancellationToken, out var declaration)
            || declaration.SyntaxTree != model.SyntaxTree
            || model.GetOperation(declaration, cancellationToken) is not { } body)
        {
            return false;
        }

        return this.ObservedUse(parameter, body, cancellationToken, depth);
    }

    private bool ObservedUse(ISymbol symbol, IOperation declaration, CancellationToken cancellationToken, int depth)
    {
        var scope = declaration;
        while (scope.Parent is { } parent && scope is not (IBlockOperation or ILoopOperation))
        {
            scope = parent;
        }

        var after = symbol is IParameterSymbol ? declaration.Syntax.SpanStart : declaration.Syntax.Span.End;
        foreach (var use in scope.Descendants())
        {
            if (use.Syntax.SpanStart < after || !IsReference(use, symbol) || LocalValues.IsDeferred(use.Syntax, declaration.Syntax))
            {
                continue;
            }

            if (use.Parent is IAssignmentOperation assignment && assignment.Target == use
                || use.Parent is IArgumentOperation { Parameter.RefKind: RefKind.Ref or RefKind.Out })
            {
                return false;
            }

            if (this.IsObserved(use, cancellationToken, depth + 1))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsReference(IOperation use, ISymbol symbol) => use switch
    {
        ILocalReferenceOperation local => SymbolEqualityComparer.Default.Equals(local.Local, symbol),
        IParameterReferenceOperation parameter => SymbolEqualityComparer.Default.Equals(parameter.Parameter, symbol),
        _ => false,
    };
}
