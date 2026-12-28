// =============================================================================
// <copyright file="CancellationAndDeadlineScopeSemaphores.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Generic;
using System.Threading;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The tightened BFI018 (U-10) that BFI023 carries: a <c>SemaphoreSlim</c> used as a mutex, as a wake signal or as the
/// value of a keyed map belongs to <c>AsyncMutex</c>, <c>AsyncMonotonicWakeSignal</c> and <c>KeyedAsyncMutex</c>. The
/// diagnostics carry the id of BFI018. The owners are the <c>semaphoreOwners</c> list of the BFI023 scope.
/// </summary>
/// <remarks>
/// <para>
/// <b>Construction.</b> <c>new SemaphoreSlim(...)</c>, and a constructor initializer <c>: base(...)</c> of a derived
/// semaphore, is reported when its constant arguments make a wake or a mutex: an initial count of 0 (a wake, with any
/// maximum), a maximum of 1 (a binary semaphore, with any initial count), or the one-argument form with 1. A named
/// constant counts as its value.
/// </para>
/// <para>
/// <b>Decision: a counting semaphore stays legal.</b> The plan bans <c>SemaphoreSlim.WaitAsync</c> without a
/// qualifier, and no canonical owner replaces a throttle, so a ban on every wait would leave a legitimate throttle
/// (<c>new SemaphoreSlim(workerCount, workerCount)</c>) without an owner. A semaphore whose initial count is a
/// constant of 2 or more, or is not a constant, with a maximum that is not the constant 1, is therefore a throttle
/// and is not reported. A variable that holds 0 or 1 at run time is not seen.
/// </para>
/// <para>
/// <b>Wait.</b> A call or a method group of <c>Wait</c> or <c>WaitAsync</c> is reported when the semaphore is a field,
/// a property or a local whose declaration initializer is such a wake or mutex construction in this compilation, and
/// when it is a field or a property of an owner type that code outside the owners reaches. A semaphore of unknown
/// origin (a parameter, or a field that a constructor assigns) is not reported at the wait: its construction is
/// reported where it stands.
/// </para>
/// <para>
/// <b>Keyed maps.</b> A field, a property, a parameter, a method return type, a local and an object creation are
/// reported when the type is a keyed map of semaphores: a generic type with <c>SemaphoreSlim</c> as a type argument
/// that is, or implements, <c>IEnumerable&lt;KeyValuePair&lt;TKey, SemaphoreSlim&gt;&gt;</c>. That covers
/// <c>ConcurrentDictionary</c> and <c>Dictionary</c>, which the plan names, and also the interfaces and the immutable
/// and frozen maps, so that a change of the declared type does not turn the rule off. An object creation is not
/// reported a second time when it initializes a declaration that is itself reported.
/// </para>
/// </remarks>
internal sealed class CancellationAndDeadlineScopeSemaphores
{
    private const string SemaphoreName = "System.Threading.SemaphoreSlim";
    private const string PairName = "System.Collections.Generic.KeyValuePair`2";
    private const string SequenceName = "System.Collections.Generic.IEnumerable`1";
    private const string InitialCountName = "initialCount";
    private const string MaximumCountName = "maxCount";
    private const string WakeEntryPoint = "AsyncMonotonicWakeSignal";
    private const string MutexEntryPoint = "AsyncMutex, or KeyedAsyncMutex<TKey> for one gate for each key";
    private const string MapEntryPoint = "KeyedAsyncMutex<TKey>";

    private readonly INamedTypeSymbol? semaphore;
    private readonly INamedTypeSymbol? pair;
    private readonly INamedTypeSymbol? sequence;
    private readonly HashSet<string> owners;
    private readonly RuleReporter reporter;

    /// <summary>Initializes a new instance of the <see cref="CancellationAndDeadlineScopeSemaphores"/> class.</summary>
    /// <param name="symbols">The shared symbol cache.</param>
    /// <param name="owners">The fully qualified metadata names of the semaphore owners.</param>
    /// <param name="reporter">The reporter.</param>
    public CancellationAndDeadlineScopeSemaphores(BfiSymbolCache symbols, HashSet<string> owners, RuleReporter reporter)
    {
        this.semaphore = symbols.Type(SemaphoreName);
        this.pair = symbols.Type(PairName);
        this.sequence = symbols.Type(SequenceName);
        this.owners = owners;
        this.reporter = reporter;
    }

    private enum Shape
    {
        Counting,
        Wake,
        Mutex,
    }

    /// <summary>Gets a value indicating whether the compilation sees <c>SemaphoreSlim</c>.</summary>
    public bool IsActive => this.semaphore is not null;

    /// <summary>Tells whether <c>SemaphoreSlim</c> declares a method.</summary>
    /// <param name="method">The method that an operation uses.</param>
    /// <returns><see langword="true"/> when it is a member of <c>SemaphoreSlim</c>.</returns>
    public bool Declares(IMethodSymbol method) =>
        this.semaphore is not null && SymbolEqualityComparer.Default.Equals(method.ContainingType, this.semaphore);

    /// <summary>Checks a call or a method group of a member of <c>SemaphoreSlim</c>.</summary>
    /// <param name="context">The operation context.</param>
    /// <param name="method">The member.</param>
    /// <param name="instance">The semaphore that the member is used on.</param>
    public void CheckMember(OperationAnalysisContext context, IMethodSymbol method, IOperation? instance)
    {
        if (TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
        {
            return;
        }

        if (method.MethodKind == MethodKind.Constructor)
        {
            this.CheckConstruction(context, BaseArguments(context.Operation.Syntax));
            return;
        }

        if (method.Name is not ("Wait" or "WaitAsync") || Holder(instance) is not { } holder)
        {
            return;
        }

        if (holder is not ILocalSymbol && TypeNames.EnclosingIn(holder, this.owners) is { } owner)
        {
            this.Report(context, "SemaphoreSlim." + method.Name + " on the semaphore " + holder.Name + " of owner " + owner.Name, MutexEntryPoint);
            return;
        }

        var shape = DeclaredShape(holder, context.Operation.SemanticModel, context.CancellationToken);
        if (shape == Shape.Counting)
        {
            return;
        }

        this.Report(
            context,
            "SemaphoreSlim." + method.Name + " on the " + Describe(shape) + " " + holder.Name,
            shape == Shape.Wake ? WakeEntryPoint : MutexEntryPoint);
    }

    /// <summary>Checks an object creation: a wake or mutex semaphore, or a keyed map of semaphores.</summary>
    /// <param name="context">The operation context.</param>
    /// <param name="creation">The creation.</param>
    public void CheckCreation(OperationAnalysisContext context, IObjectCreationOperation creation)
    {
        if (this.semaphore is null || TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
        {
            return;
        }

        if (SymbolEqualityComparer.Default.Equals(creation.Type, this.semaphore))
        {
            this.CheckConstruction(context, (creation.Syntax as BaseObjectCreationExpressionSyntax)?.ArgumentList);
            return;
        }

        if (!this.IsSemaphoreMap(creation.Type) || this.IsSemaphoreMap(InitializedType(creation)))
        {
            return;
        }

        this.Report(context, "new " + Display(creation.Type), MapEntryPoint);
    }

    /// <summary>
    /// Checks the declared type of a field, a property, a parameter or a method return, and the base type and the
    /// interfaces of a type, so a class that derives from a keyed map of semaphores is reported as the map is.
    /// </summary>
    /// <param name="context">The symbol context.</param>
    public void CheckDeclaredSymbol(SymbolAnalysisContext context)
    {
        var symbol = context.Symbol;
        var type = symbol switch
        {
            IFieldSymbol field => field.Type,
            IPropertySymbol property => property.Type,
            IParameterSymbol parameter => parameter.Type,
            IMethodSymbol { AssociatedSymbol: null } method => method.ReturnType,
            INamedTypeSymbol declared => this.MapContract(declared),
            _ => null,
        };
        if (!this.IsSemaphoreMap(type) || symbol.IsImplicitlyDeclared || TypeNames.EnclosingIn(symbol, this.owners) is not null)
        {
            return;
        }

        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.ConcurrentMutationAndOrdering,
            RoslynSymbols.SourceLocationOrNone(symbol),
            Display(type) + " " + symbol.Name,
            CancellationAndDeadlineScopeRule.Place(symbol.ContainingSymbol),
            MapEntryPoint);
    }

    /// <summary>Checks the declared type of a local.</summary>
    /// <param name="context">The operation context of an <see cref="IVariableDeclaratorOperation"/>.</param>
    public void CheckLocal(OperationAnalysisContext context)
    {
        var local = ((IVariableDeclaratorOperation)context.Operation).Symbol;
        if (!this.IsSemaphoreMap(local.Type) || TypeNames.EnclosingIn(context.ContainingSymbol, this.owners) is not null)
        {
            return;
        }

        this.Report(context, Display(local.Type) + " " + local.Name, MapEntryPoint);
    }

    private static ISymbol? Holder(IOperation? instance) =>
        RoslynUnwrap.AllConversions(instance) switch
        {
            ILocalReferenceOperation local => local.Local,
            IFieldReferenceOperation field => field.Field,
            IPropertyReferenceOperation property => property.Property,
            _ => null,
        };

    private static string Describe(Shape shape) =>
        shape == Shape.Wake ? "SemaphoreSlim(0, ...) wake signal" : "SemaphoreSlim(1, 1) mutex";

    private static ArgumentListSyntax? BaseArguments(SyntaxNode syntax) =>
        syntax switch
        {
            ConstructorInitializerSyntax initializer => initializer.ArgumentList,
            PrimaryConstructorBaseTypeSyntax primary => primary.ArgumentList,
            _ => null,
        };

    private static string Display(ITypeSymbol? type) =>
        type?.WithNullableAnnotation(NullableAnnotation.NotAnnotated).ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat) ?? "keyed SemaphoreSlim map";

    private static ITypeSymbol? InitializedType(IOperation creation) =>
        RoslynUnwrap.FirstConsumingParent(creation) switch
        {
            IVariableInitializerOperation { Parent: IVariableDeclaratorOperation declarator } => declarator.Symbol.Type,
            IFieldInitializerOperation { InitializedFields.Length: > 0 } field => field.InitializedFields[0].Type,
            IPropertyInitializerOperation { InitializedProperties.Length: > 0 } property => property.InitializedProperties[0].Type,
            _ => null,
        };

    private static Shape DeclaredShape(ISymbol holder, SemanticModel? model, CancellationToken cancellationToken)
    {
        ExpressionSyntax? value = null;
        if (RoslynSymbols.TryGetFirstSyntax<VariableDeclaratorSyntax>(holder, cancellationToken, out var declarator))
        {
            value = declarator.Initializer?.Value;
        }
        else if (RoslynSymbols.TryGetFirstSyntax<PropertyDeclarationSyntax>(holder, cancellationToken, out var property))
        {
            value = property.Initializer?.Value;
        }

        return RoslynUnwrap.TransparentSyntax(value) is BaseObjectCreationExpressionSyntax creation
            ? ShapeOf(creation.ArgumentList, model, cancellationToken)
            : Shape.Counting;
    }

    private static Shape ShapeOf(ArgumentListSyntax? list, SemanticModel? model, CancellationToken cancellationToken)
    {
        if (list is null || list.Arguments.Count == 0)
        {
            return Shape.Counting;
        }

        var initial = Count(list, 0, InitialCountName, model, cancellationToken);
        var maximum = Count(list, 1, MaximumCountName, model, cancellationToken);
        if (initial == 0)
        {
            return Shape.Wake;
        }

        if (maximum == 1)
        {
            return Shape.Mutex;
        }

        return initial == 1 && list.Arguments.Count == 1 ? Shape.Mutex : Shape.Counting;
    }

    private static int? Count(ArgumentListSyntax list, int ordinal, string name, SemanticModel? model, CancellationToken cancellationToken)
    {
        ArgumentSyntax? found = null;
        for (var index = 0; index < list.Arguments.Count; index++)
        {
            var argument = list.Arguments[index];
            var label = argument.NameColon?.Name.Identifier.ValueText;
            if (label == name || (label is null && index == ordinal))
            {
                found = argument;
            }
        }

        return found is null ? null : Constant(found.Expression, model, cancellationToken);
    }

    private static int? Constant(ExpressionSyntax expression, SemanticModel? model, CancellationToken cancellationToken)
    {
        var inner = RoslynUnwrap.TransparentSyntax(expression);
        if (inner is LiteralExpressionSyntax { Token.Value: int literal })
        {
            return literal;
        }

        if (inner is null || model is null || !ReferenceEquals(model.SyntaxTree, inner.SyntaxTree))
        {
            return null;
        }

        return model.GetConstantValue(inner, cancellationToken) is { HasValue: true, Value: int constant } ? constant : null;
    }

    private void CheckConstruction(OperationAnalysisContext context, ArgumentListSyntax? list)
    {
        var shape = ShapeOf(list, context.Operation.SemanticModel, context.CancellationToken);
        if (shape == Shape.Counting)
        {
            return;
        }

        this.Report(
            context,
            shape == Shape.Wake ? "new SemaphoreSlim(0, ...) as a wake signal" : "new SemaphoreSlim(1, 1) as a mutex",
            shape == Shape.Wake ? WakeEntryPoint : MutexEntryPoint);
    }

    private void Report(OperationAnalysisContext context, string text, string entryPoint) =>
        this.reporter.Report(
            context.ReportDiagnostic,
            BfiCatalog.ConcurrentMutationAndOrdering,
            context.Operation.Syntax.GetLocation(),
            text,
            CancellationAndDeadlineScopeRule.Place(context.ContainingSymbol),
            entryPoint);

    private bool IsSemaphoreMap(ITypeSymbol? type)
    {
        if (type is not INamedTypeSymbol { IsGenericType: true } named || !this.HasSemaphoreArgument(named))
        {
            return false;
        }

        if (this.IsSemaphorePairs(named))
        {
            return true;
        }

        foreach (var contract in named.AllInterfaces)
        {
            if (this.IsSemaphorePairs(contract))
            {
                return true;
            }
        }

        return false;
    }

    private ITypeSymbol? MapContract(INamedTypeSymbol declared)
    {
        if (this.IsSemaphoreMap(declared.BaseType))
        {
            return declared.BaseType;
        }

        foreach (var contract in declared.Interfaces)
        {
            if (this.IsSemaphoreMap(contract))
            {
                return contract;
            }
        }

        return null;
    }

    private bool HasSemaphoreArgument(INamedTypeSymbol type)
    {
        foreach (var argument in type.TypeArguments)
        {
            if (SymbolEqualityComparer.Default.Equals(argument, this.semaphore))
            {
                return true;
            }
        }

        return false;
    }

    private bool IsSemaphorePairs(INamedTypeSymbol type) =>
        this.sequence is not null
        && this.pair is not null
        && SymbolEqualityComparer.Default.Equals(type.OriginalDefinition, this.sequence)
        && type.TypeArguments[0] is INamedTypeSymbol element
        && SymbolEqualityComparer.Default.Equals(element.OriginalDefinition, this.pair)
        && SymbolEqualityComparer.Default.Equals(element.TypeArguments[1], this.semaphore);
}
