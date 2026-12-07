// -----------------------------------------------------------------------
// <copyright file="StateReducerIncrementalGenerator.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Runtime.CompilerServices;

using Strategos.Generators.Diagnostics;
using Strategos.Generators.Emitters;
using Strategos.Generators.Helpers;
using Strategos.Generators.Models;

namespace Strategos.Generators;

/// <summary>
/// Incremental source generator that produces state reducer classes
/// from records/structs marked with [WorkflowState] attribute.
/// </summary>
[Generator]
public sealed class StateReducerIncrementalGenerator : IIncrementalGenerator
{
    private const string WorkflowStateAttributeFullName = "Strategos.Attributes.WorkflowStateAttribute";
    private const string AppendAttributeFullName = "Strategos.Attributes.AppendAttribute";
    private const string MergeAttributeFullName = "Strategos.Attributes.MergeAttribute";

    private static readonly ConditionalWeakTable<SyntaxTree, StateTreeMemo> DeclarationMemoTable = new();

    // Find all classes/records/structs with [WorkflowState] attribute
    //
    // Register source output for each state type
    //
    // In the lambda passed to RegisterSourceOutput:
    // Report diagnostics
    //
    // Generate source if model is valid

    /// <inheritdoc />
    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        var stateDeclarations = context.SyntaxProvider
            .ForAttributeWithMetadataName(
                WorkflowStateAttributeFullName,
                predicate: static (node, _) => IsValidTargetNode(node),
                transform: static (ctx, ct) => TransformToResult(ctx, ct));

        var stateModels = stateDeclarations
            .Where(static result => result.Model is not null)
            .Select(static (result, _) => result.Model!);

        context.RegisterSourceOutput(stateModels, static (spc, model) =>
        {
            var source = StateReducerEmitter.Emit(model);
            var hintName = $"{model.ReducerClassName}.g.cs";
            GeneratedCodeStamper.AddStampedSource(spc, hintName, source);
        });

        var stateDiagnostics = stateDeclarations
            .SelectMany(static (result, _) => result.Diagnostics.AsImmutableArray())
            .Collect()
            .Select(static (items, _) => new EquatableArray<EquatableDiagnostic>(items));

        context.RegisterSourceOutput(stateDiagnostics, static (spc, diagnostics) =>
        {
            foreach (var diagnostic in diagnostics.AsImmutableArray())
            {
                spc.ReportDiagnostic(diagnostic.ToDiagnostic());
            }
        });
    }

    private static bool IsValidTargetNode(SyntaxNode node)
    {
        return node is RecordDeclarationSyntax or ClassDeclarationSyntax or StructDeclarationSyntax;
    }

    // Get type symbol
    //
    // Get namespace
    //
    // Get type name
    //
    // Extract properties with their kinds (and validate attribute usage)
    private static StateReducerGeneratorResult TransformToResult(
        GeneratorAttributeSyntaxContext context,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();

        var compilation = context.SemanticModel.Compilation;
        var stamp = CompilationDeclarationFingerprint.GetStamp(compilation);
        var treeMemo = DeclarationMemoTable.GetOrCreateValue(context.TargetNode.SyntaxTree);
        if (treeMemo.TryGet(context.TargetNode.Span, stamp, compilation, out var cachedResult))
        {
            return cachedResult;
        }

        var diagnostics = new List<Diagnostic>();

        var symbol = context.TargetSymbol as INamedTypeSymbol;
        if (symbol is null)
        {
            return new StateReducerGeneratorResult(null, EquatableDiagnostic.FromDiagnostics(diagnostics));
        }

        var ns = symbol.ContainingNamespace?.ToDisplayString();
        if (string.IsNullOrEmpty(ns) || ns == "<global namespace>")
        {
            return new StateReducerGeneratorResult(null, EquatableDiagnostic.FromDiagnostics(diagnostics));
        }

        var typeName = symbol.Name;

        var properties = ExtractProperties(symbol, compilation, diagnostics);

        var model = new StateModel(
            TypeName: typeName,
            Namespace: ns!,
            Properties: properties);

        var result = new StateReducerGeneratorResult(model, EquatableDiagnostic.FromDiagnostics(diagnostics));
        if (result.Diagnostics.IsEmpty)
        {
            var declaringTrees = CompilationDeclarationFingerprint.GetDeclaringTrees(
                symbol,
                context.TargetNode.SyntaxTree);
            treeMemo.Store(context.TargetNode.Span, stamp, declaringTrees, result);
        }

        return result;
    }

    // Cache well-known types once per compilation context for all properties
    //
    // Skip non-public properties
    //
    // Skip write-only properties
    //
    // Determine property kind based on attributes (with validation)
    private static IReadOnlyList<StatePropertyModel> ExtractProperties(
        INamedTypeSymbol symbol,
        Compilation compilation,
        List<Diagnostic> diagnostics)
    {
        var properties = new List<StatePropertyModel>();

        var wellKnownTypes = WellKnownTypes.FromCompilation(compilation);

        foreach (var member in symbol.GetMembers())
        {
            if (member is not IPropertySymbol property)
            {
                continue;
            }

            if (property.DeclaredAccessibility != Accessibility.Public)
            {
                continue;
            }

            if (property.GetMethod is null)
            {
                continue;
            }

            var kind = GetPropertyKind(property, wellKnownTypes, diagnostics);

            properties.Add(new StatePropertyModel(
                Name: property.Name,
                TypeName: property.Type.ToDisplayString(),
                Kind: kind));
        }

        return properties;
    }

    // Validate that the property type implements IEnumerable<T>
    //
    // Validate that the property type is a dictionary type
    private static StatePropertyKind GetPropertyKind(
        IPropertySymbol property,
        WellKnownTypes wellKnownTypes,
        List<Diagnostic> diagnostics)
    {
        foreach (var attribute in property.GetAttributes())
        {
            var fullName = attribute.AttributeClass?.ToDisplayString();

            if (fullName == AppendAttributeFullName)
            {
                if (!IsCollectionType(property.Type, wellKnownTypes))
                {
                    var location = GetPropertyLocation(property);
                    diagnostics.Add(Diagnostic.Create(
                        StateReducerDiagnostics.AppendOnNonCollection,
                        location,
                        property.Name,
                        property.Type.ToDisplayString()));
                }
                else if (IsMutableAppendCollectionType(property.Type, wellKnownTypes))
                {
                    var location = GetPropertyLocation(property);
                    diagnostics.Add(Diagnostic.Create(
                        StateReducerDiagnostics.AppendOnMutableCollection,
                        location,
                        property.Name,
                        property.Type.ToDisplayString()));
                }

                return StatePropertyKind.Append;
            }

            if (fullName == MergeAttributeFullName)
            {
                if (!IsDictionaryType(property.Type, wellKnownTypes))
                {
                    var location = GetPropertyLocation(property);
                    diagnostics.Add(Diagnostic.Create(
                        StateReducerDiagnostics.MergeOnNonDictionary,
                        location,
                        property.Name,
                        property.Type.ToDisplayString()));
                }
                else if (IsMutableMergeDictionaryType(property.Type, wellKnownTypes))
                {
                    var location = GetPropertyLocation(property);
                    diagnostics.Add(Diagnostic.Create(
                        StateReducerDiagnostics.MergeOnMutableDictionary,
                        location,
                        property.Name,
                        property.Type.ToDisplayString()));
                }

                return StatePropertyKind.Merge;
            }
        }

        return StatePropertyKind.Standard;
    }

    // Check if type implements IEnumerable<T> (but not string)
    //
    // Check if type itself is IEnumerable<T> (for interface types)
    //
    // Check if the type implements IEnumerable<T>
    private static bool IsCollectionType(ITypeSymbol type, WellKnownTypes wellKnownTypes)
    {
        if (type.SpecialType == SpecialType.System_String)
        {
            return false;
        }

        if (wellKnownTypes.EnumerableT is null)
        {
            return false;
        }

        if (type is INamedTypeSymbol namedType && namedType.IsGenericType)
        {
            var originalDef = namedType.OriginalDefinition;
            if (originalDef.Equals(wellKnownTypes.EnumerableT, SymbolEqualityComparer.Default))
            {
                return true;
            }
        }

        return type.AllInterfaces.Any(i =>
            i.OriginalDefinition.Equals(wellKnownTypes.EnumerableT, SymbolEqualityComparer.Default));
    }

    // Check if type implements IReadOnlyDictionary<TKey, TValue> or IDictionary<TKey, TValue>
    //
    // Check if type itself is the dictionary type (for interface types)
    //
    // Check if type implements the dictionary interface
    private static bool IsDictionaryType(ITypeSymbol type, WellKnownTypes wellKnownTypes)
    {
        if (wellKnownTypes.ReadOnlyDictT is null && wellKnownTypes.DictT is null)
        {
            return false;
        }

        if (type is INamedTypeSymbol namedType && namedType.IsGenericType)
        {
            var originalDef = namedType.OriginalDefinition;
            if ((wellKnownTypes.ReadOnlyDictT is not null && originalDef.Equals(wellKnownTypes.ReadOnlyDictT, SymbolEqualityComparer.Default))
                || (wellKnownTypes.DictT is not null && originalDef.Equals(wellKnownTypes.DictT, SymbolEqualityComparer.Default)))
            {
                return true;
            }
        }

        return type.AllInterfaces.Any(i =>
            (wellKnownTypes.ReadOnlyDictT is not null && i.OriginalDefinition.Equals(wellKnownTypes.ReadOnlyDictT, SymbolEqualityComparer.Default))
            || (wellKnownTypes.DictT is not null && i.OriginalDefinition.Equals(wellKnownTypes.DictT, SymbolEqualityComparer.Default)));
    }

    private static bool IsMutableAppendCollectionType(ITypeSymbol type, WellKnownTypes wellKnownTypes)
    {
        if (type is IArrayTypeSymbol)
        {
            return true;
        }

        return type is INamedTypeSymbol { IsGenericType: true } namedType
            && wellKnownTypes.ListT is not null
            && namedType.OriginalDefinition.Equals(wellKnownTypes.ListT, SymbolEqualityComparer.Default);
    }

    private static bool IsMutableMergeDictionaryType(ITypeSymbol type, WellKnownTypes wellKnownTypes)
    {
        if (type is not INamedTypeSymbol { IsGenericType: true } namedType)
        {
            return false;
        }

        var originalDef = namedType.OriginalDefinition;
        return (wellKnownTypes.ConcreteDictT is not null && originalDef.Equals(wellKnownTypes.ConcreteDictT, SymbolEqualityComparer.Default))
            || (wellKnownTypes.DictT is not null && originalDef.Equals(wellKnownTypes.DictT, SymbolEqualityComparer.Default));
    }

    /// <summary>
    /// Caches well-known type symbols from the compilation to avoid repeated lookups.
    /// </summary>
    private sealed class WellKnownTypes
    {
        private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<Compilation, WellKnownTypes> Cache = new();

        /// <summary>
        /// Gets the IEnumerable{T} type symbol.
        /// </summary>
        public INamedTypeSymbol? EnumerableT { get; init; }

        /// <summary>
        /// Gets the List{T} type symbol.
        /// </summary>
        public INamedTypeSymbol? ListT { get; init; }

        /// <summary>
        /// Gets the IReadOnlyDictionary{TKey, TValue} type symbol.
        /// </summary>
        public INamedTypeSymbol? ReadOnlyDictT { get; init; }

        /// <summary>
        /// Gets the IDictionary{TKey, TValue} type symbol.
        /// </summary>
        public INamedTypeSymbol? DictT { get; init; }

        /// <summary>
        /// Gets the Dictionary{TKey, TValue} type symbol.
        /// </summary>
        public INamedTypeSymbol? ConcreteDictT { get; init; }

        /// <summary>
        /// Gets or creates a cached <see cref="WellKnownTypes"/> instance for the compilation.
        /// </summary>
        /// <param name="compilation">The compilation to extract type symbols from.</param>
        /// <returns>A cached <see cref="WellKnownTypes"/> instance.</returns>
        public static WellKnownTypes FromCompilation(Compilation compilation) =>
            Cache.GetValue(compilation, static c => new WellKnownTypes
            {
                EnumerableT = c.GetTypeByMetadataName("System.Collections.Generic.IEnumerable`1"),
                ListT = c.GetTypeByMetadataName("System.Collections.Generic.List`1"),
                ReadOnlyDictT = c.GetTypeByMetadataName("System.Collections.Generic.IReadOnlyDictionary`2"),
                DictT = c.GetTypeByMetadataName("System.Collections.Generic.IDictionary`2"),
                ConcreteDictT = c.GetTypeByMetadataName("System.Collections.Generic.Dictionary`2"),
            });
    }

    private static Location GetPropertyLocation(IPropertySymbol property)
    {
        var syntaxRef = property.DeclaringSyntaxReferences.FirstOrDefault();
        return syntaxRef?.GetSyntax().GetLocation() ?? Location.None;
    }

    /// <summary>
    /// Result of transforming a state declaration, including model and value-equatable diagnostics.
    /// </summary>
    private sealed record StateReducerGeneratorResult(
        StateModel? Model,
        EquatableArray<EquatableDiagnostic> Diagnostics);

    private sealed class StateTreeMemo
    {
        private readonly object _sync = new();
        private Dictionary<TextSpan, (CompilationDeclarationStamp Stamp, ImmutableArray<SyntaxTree> DeclaringTrees, StateReducerGeneratorResult Result)>? _entries;

        public bool TryGet(
            TextSpan span,
            CompilationDeclarationStamp stamp,
            Compilation compilation,
            out StateReducerGeneratorResult result)
        {
            lock (_sync)
            {
                if (_entries is not null
                    && _entries.TryGetValue(span, out var entry)
                    && entry.Stamp.Equals(stamp)
                    && CompilationDeclarationFingerprint.ContainsAllTrees(compilation, entry.DeclaringTrees))
                {
                    result = entry.Result;
                    return true;
                }
            }

            result = null!;
            return false;
        }

        public void Store(
            TextSpan span,
            CompilationDeclarationStamp stamp,
            ImmutableArray<SyntaxTree> declaringTrees,
            StateReducerGeneratorResult result)
        {
            lock (_sync)
            {
                _entries ??= new Dictionary<TextSpan, (CompilationDeclarationStamp, ImmutableArray<SyntaxTree>, StateReducerGeneratorResult)>(2);
                _entries[span] = (stamp, declaringTrees, result);
            }
        }
    }
}
