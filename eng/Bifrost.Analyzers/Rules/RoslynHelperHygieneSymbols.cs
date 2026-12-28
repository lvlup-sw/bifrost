// =============================================================================
// <copyright file="RoslynHelperHygieneSymbols.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Threading;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// The Roslyn API symbols that BFI025 watches, resolved once for a compilation, and the classification of one
/// operation against them. An instance is immutable, so the concurrent callbacks of the rule share it.
/// </summary>
/// <remarks>
/// A member name is compared first, because a string switch costs less than a symbol comparison and nearly every
/// operation fails it. The declaring type is then compared by symbol identity with the types that the compilation
/// resolves for the metadata name, so a type of the same simple name in another namespace never matches.
/// </remarks>
internal sealed class RoslynHelperHygieneSymbols
{
    private readonly ImmutableArray<INamedTypeSymbol> symbolTypes;
    private readonly ImmutableArray<INamedTypeSymbol> attributeTypes;
    private readonly ImmutableArray<INamedTypeSymbol> namedTypeTypes;
    private readonly ImmutableArray<INamedTypeSymbol> arrayTypes;
    private readonly ImmutableArray<INamedTypeSymbol> pickContainers;
    private readonly ImmutableArray<INamedTypeSymbol> specialTypes;
    private readonly ImmutableArray<INamedTypeSymbol> syntaxKinds;
    private readonly ImmutableArray<INamedTypeSymbol> operationKinds;
    private readonly ImmutableArray<INamedTypeSymbol> syntaxWrappers;
    private readonly ImmutableArray<INamedTypeSymbol> operationWrappers;

    private RoslynHelperHygieneSymbols(BfiSymbolCache symbols, ImmutableArray<INamedTypeSymbol> symbolTypes)
    {
        this.symbolTypes = symbolTypes;
        this.attributeTypes = symbols.GetTypesByMetadataName("Microsoft.CodeAnalysis.AttributeData");
        this.namedTypeTypes = symbols.GetTypesByMetadataName("Microsoft.CodeAnalysis.INamedTypeSymbol");
        this.arrayTypes = symbols.GetTypesByMetadataName("System.Collections.Immutable.ImmutableArray`1");
        this.pickContainers = symbols.GetTypesByMetadataName("System.Linq.Enumerable")
            .AddRange(symbols.GetTypesByMetadataName("System.Linq.ImmutableArrayExtensions"));
        this.specialTypes = symbols.GetTypesByMetadataName("Microsoft.CodeAnalysis.SpecialType");
        this.syntaxKinds = symbols.GetTypesByMetadataName("Microsoft.CodeAnalysis.CSharp.SyntaxKind");
        this.operationKinds = symbols.GetTypesByMetadataName("Microsoft.CodeAnalysis.OperationKind");
        this.syntaxWrappers = symbols.GetTypesByMetadataName("Microsoft.CodeAnalysis.CSharp.Syntax.ParenthesizedExpressionSyntax")
            .AddRange(symbols.GetTypesByMetadataName("Microsoft.CodeAnalysis.CSharp.Syntax.CastExpressionSyntax"))
            .AddRange(symbols.GetTypesByMetadataName("Microsoft.CodeAnalysis.CSharp.Syntax.CheckedExpressionSyntax"));
        this.operationWrappers = symbols.GetTypesByMetadataName("Microsoft.CodeAnalysis.Operations.IConversionOperation")
            .AddRange(symbols.GetTypesByMetadataName("Microsoft.CodeAnalysis.Operations.IParenthesizedOperation"));
    }

    /// <summary>The Roslyn collection that a single-element read picks from.</summary>
    public enum Source
    {
        /// <summary>Not a watched collection.</summary>
        None,

        /// <summary><c>ISymbol.Locations</c>.</summary>
        Locations,

        /// <summary><c>ISymbol.DeclaringSyntaxReferences</c>.</summary>
        SyntaxReferences,

        /// <summary><c>AttributeData.ConstructorArguments</c>.</summary>
        ConstructorArguments,

        /// <summary><c>AttributeData.NamedArguments</c>.</summary>
        NamedArguments,

        /// <summary><c>INamedTypeSymbol.TypeArguments</c>, which is forbidden only beside a <c>Nullable&lt;T&gt;</c> test.</summary>
        TypeArguments,
    }

    /// <summary>The family of transparent wrapper that a test names, which decides the helper of the diagnostic.</summary>
    public enum Wrapper
    {
        /// <summary>Not a test for a wrapper.</summary>
        None,

        /// <summary><c>ParenthesizedExpressionSyntax</c> or <c>SyntaxKind.ParenthesizedExpression</c>.</summary>
        Parentheses,

        /// <summary>A cast, <c>checked</c>, <c>unchecked</c> or null-forgiving syntax wrapper.</summary>
        TransparentSyntax,

        /// <summary><c>IConversionOperation</c>, <c>IParenthesizedOperation</c> or their <c>OperationKind</c>.</summary>
        Operation,
    }

    /// <summary>Resolves the watched symbols.</summary>
    /// <param name="symbols">The symbol cache of the compilation.</param>
    /// <returns>The symbols, or <see langword="null"/> when the compilation does not reference <c>Microsoft.CodeAnalysis</c>.</returns>
    public static RoslynHelperHygieneSymbols? Create(BfiSymbolCache symbols)
    {
        var symbolTypes = symbols.GetTypesByMetadataName("Microsoft.CodeAnalysis.ISymbol");
        return symbolTypes.IsEmpty ? null : new RoslynHelperHygieneSymbols(symbols, symbolTypes);
    }

    /// <summary>
    /// Classifies a read of one element: an indexer, an index from the end, <c>ItemRef</c>, a LINQ pick such as
    /// <c>First</c> or <c>SingleOrDefault</c>, or a list pattern that binds or tests an element.
    /// </summary>
    /// <param name="operation">A property reference, implicit indexer reference, invocation or list pattern.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The watched collection that the operation reads from, directly or through one local that holds it.</returns>
    public Source SourceOfPick(IOperation operation, CancellationToken cancellationToken)
    {
        var collection = this.PickedCollection(operation);
        return collection is null ? Source.None : this.SourceOf(collection, cancellationToken);
    }

    /// <summary>Tells whether a field is <c>SpecialType.System_Nullable_T</c>.</summary>
    /// <param name="field">A constant field.</param>
    /// <returns><see langword="true"/> for the enum member.</returns>
    public bool IsNullableSpecialType(IFieldSymbol field) =>
        field.Name == "System_Nullable_T" && Contains(this.specialTypes, field.ContainingType);

    /// <summary>
    /// Tells whether the member body around an operation reads one element of <c>INamedTypeSymbol.TypeArguments</c>.
    /// An index with a constant other than zero does not count, because <c>Nullable&lt;T&gt;</c> has one argument.
    /// </summary>
    /// <param name="operation">An operation of the body.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns><see langword="true"/> when the body also unwraps a type argument.</returns>
    public bool BodyPicksTypeArgument(IOperation operation, CancellationToken cancellationToken)
    {
        foreach (var candidate in RootOf(operation).Descendants())
        {
            if (!IsNonZeroConstantIndex(candidate) && this.SourceOfPick(candidate, cancellationToken) == Source.TypeArguments)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Classifies a test for a transparent wrapper: <c>x is T</c>, a type, declaration or recursive pattern for
    /// <c>T</c>, <c>x as T</c>, or a reference to the <c>SyntaxKind</c> or <c>OperationKind</c> member of the wrapper.
    /// </summary>
    /// <param name="operation">Any operation.</param>
    /// <returns>The wrapper family, or <see cref="Wrapper.None"/>.</returns>
    public Wrapper WrapperTestOf(IOperation operation) => operation switch
    {
        IIsTypeOperation isType => this.WrapperType(isType.TypeOperand),
        ITypePatternOperation type => this.WrapperType(type.MatchedType),
        IDeclarationPatternOperation declaration => this.WrapperType(declaration.MatchedType),
        IRecursivePatternOperation { Syntax: RecursivePatternSyntax { Type: not null } } recursive => this.WrapperType(recursive.MatchedType),
        IConversionOperation { IsTryCast: true } tryCast => this.WrapperType(tryCast.Type),
        IFieldReferenceOperation { Field.IsConst: true } kind => this.WrapperKind(kind.Field),
        _ => Wrapper.None,
    };

    private static bool Contains(ImmutableArray<INamedTypeSymbol> candidates, ITypeSymbol? type)
    {
        if (type is null)
        {
            return false;
        }

        foreach (var candidate in candidates)
        {
            if (SymbolEqualityComparer.Default.Equals(candidate, type.OriginalDefinition))
            {
                return true;
            }
        }

        return false;
    }

    private static IOperation RootOf(IOperation operation)
    {
        var root = operation;
        for (var parent = operation.Parent; parent is not null; parent = parent.Parent)
        {
            root = parent;
        }

        return root;
    }

    private static bool IsNonZeroConstantIndex(IOperation operation) =>
        operation is IPropertyReferenceOperation { Property.IsIndexer: true, Arguments.Length: 1 } indexer
        && indexer.Arguments[0].Value.ConstantValue is { HasValue: true, Value: int index }
        && index != 0;

    private static bool IsPickName(string name) => name switch
    {
        "First" or "FirstOrDefault" or "Single" or "SingleOrDefault" => true,
        "Last" or "LastOrDefault" or "ElementAt" or "ElementAtOrDefault" => true,
        _ => false,
    };

    private static IOperation? ReceiverArgument(IInvocationOperation invocation)
    {
        foreach (var argument in invocation.Arguments)
        {
            if (argument.Parameter is { Ordinal: 0 })
            {
                return argument.Value;
            }
        }

        return null;
    }

    private static bool PicksAnElement(IListPatternOperation list)
    {
        foreach (var element in list.Patterns)
        {
            if (element is not (IDiscardPatternOperation or ISlicePatternOperation))
            {
                return true;
            }
        }

        return false;
    }

    private static IOperation? ListSubject(IListPatternOperation list)
    {
        IOperation pattern = list;
        while (pattern.Parent is IBinaryPatternOperation or INegatedPatternOperation)
        {
            pattern = pattern.Parent;
        }

        return pattern.Parent switch
        {
            IPropertySubpatternOperation member => member.Member,
            IIsPatternOperation isPattern => isPattern.Value,
            IPatternCaseClauseOperation { Parent.Parent: ISwitchOperation statement } => statement.Value,
            ISwitchExpressionArmOperation { Parent: ISwitchExpressionOperation expression } => expression.Value,
            _ => null,
        };
    }

    private static IOperation? InitializerOf(ILocalSymbol local, SemanticModel? model, CancellationToken cancellationToken)
    {
        if (model is null || !RoslynSymbols.TryGetFirstSyntax<VariableDeclaratorSyntax>(local, cancellationToken, out var declarator))
        {
            return null;
        }

        if (declarator.Initializer is not { Value: var value } || declarator.SyntaxTree != model.SyntaxTree)
        {
            return null;
        }

        return RoslynUnwrap.AllConversions(model.GetOperation(value, cancellationToken));
    }

    private IOperation? PickedCollection(IOperation operation) => operation switch
    {
        IPropertyReferenceOperation { Property.IsIndexer: true } indexer => indexer.Instance,
        IImplicitIndexerReferenceOperation fromEnd => fromEnd.Instance,
        IInvocationOperation invocation => this.PickReceiver(invocation),
        IListPatternOperation list when PicksAnElement(list) => ListSubject(list),
        _ => null,
    };

    private IOperation? PickReceiver(IInvocationOperation invocation)
    {
        var method = invocation.TargetMethod;
        if (method.Name == "ItemRef")
        {
            return Contains(this.arrayTypes, method.ContainingType) ? invocation.Instance : null;
        }

        return IsPickName(method.Name) && Contains(this.pickContainers, method.ContainingType) ? ReceiverArgument(invocation) : null;
    }

    private Source SourceOf(IOperation collection, CancellationToken cancellationToken)
    {
        var value = RoslynUnwrap.AllConversions(collection);
        if (value is IPropertyReferenceOperation direct)
        {
            return this.Classify(direct.Property);
        }

        if (value is not ILocalReferenceOperation { Local: var local } || !Contains(this.arrayTypes, local.Type))
        {
            return Source.None;
        }

        return InitializerOf(local, value.SemanticModel, cancellationToken) is IPropertyReferenceOperation held
            ? this.Classify(held.Property)
            : Source.None;
    }

    private Source Classify(IPropertySymbol property) => property.Name switch
    {
        "Locations" when Contains(this.symbolTypes, property.ContainingType) => Source.Locations,
        "DeclaringSyntaxReferences" when Contains(this.symbolTypes, property.ContainingType) => Source.SyntaxReferences,
        "ConstructorArguments" when Contains(this.attributeTypes, property.ContainingType) => Source.ConstructorArguments,
        "NamedArguments" when Contains(this.attributeTypes, property.ContainingType) => Source.NamedArguments,
        "TypeArguments" when Contains(this.namedTypeTypes, property.ContainingType) => Source.TypeArguments,
        _ => Source.None,
    };

    private Wrapper WrapperType(ITypeSymbol? type) => type?.Name switch
    {
        "ParenthesizedExpressionSyntax" when Contains(this.syntaxWrappers, type) => Wrapper.Parentheses,
        "CastExpressionSyntax" or "CheckedExpressionSyntax" when Contains(this.syntaxWrappers, type) => Wrapper.TransparentSyntax,
        "IConversionOperation" or "IParenthesizedOperation" when Contains(this.operationWrappers, type) => Wrapper.Operation,
        _ => Wrapper.None,
    };

    private Wrapper WrapperKind(IFieldSymbol kind) => kind.Name switch
    {
        "ParenthesizedExpression" when Contains(this.syntaxKinds, kind.ContainingType) => Wrapper.Parentheses,
        "CastExpression" or "CheckedExpression" or "UncheckedExpression" or "SuppressNullableWarningExpression"
            when Contains(this.syntaxKinds, kind.ContainingType) => Wrapper.TransparentSyntax,
        "Conversion" or "Parenthesized" when Contains(this.operationKinds, kind.ContainingType) => Wrapper.Operation,
        _ => Wrapper.None,
    };
}
