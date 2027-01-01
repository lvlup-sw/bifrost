// =============================================================================
// <copyright file="LiveProductionWiringRule.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Collections.Immutable;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Bifrost.Analyzers.Rules;

/// <summary>
/// BFI033 (U-23): enforces live production wiring across Ring 1 product assemblies:
/// (1) requires every <c>[TestSeam]</c> member to declare a non-empty <c>Reason</c> and rejects
/// <c>[TestSeam]</c> on store owner types, <c>[SingleRowStoreCommand]</c> methods, raw Npgsql
/// command/batch wrappers, and <c>GroupCommitLane&lt;TIn, TOut&gt;</c> members; and
/// (2) requires every non-shared, non-generated <c>private</c> method (and every <c>internal</c>
/// method in Ring 1 assemblies that do not expose <c>InternalsVisibleTo</c> to another Ring 1
/// product assembly) to be transitively reachable from a production root or valid <c>[TestSeam]</c>.
/// </summary>
internal static class LiveProductionWiringRule
{
    private const string StoreTypesList = "storeTypes";
    private const string SingleRowStoreCommandAttributeName = "SingleRowStoreCommandAttribute";
    private const string TestSeamAttributeName = "TestSeamAttribute";
    private const string InternalsVisibleToFullName = "System.Runtime.CompilerServices.InternalsVisibleToAttribute";
    private const string DurablePositionCatalogAttributeName = "DurablePositionCatalogAttribute";
    private const string DurablePositionAttributeName = "DurablePositionAttribute";

    /// <summary>Gets the string list names read from the rule scope.</summary>
    public static ImmutableArray<string> ListNames { get; } = ImmutableArray.Create(StoreTypesList);

    /// <summary>Gets the setting names read from the rule scope (none for BFI033).</summary>
    public static ImmutableArray<string> SettingNames => ImmutableArray<string>.Empty;

    /// <summary>Registers BFI033 for one compilation.</summary>
    /// <param name="start">The compilation start context.</param>
    /// <param name="scope">The rule scope.</param>
    /// <param name="configuration">The full convention configuration.</param>
    /// <param name="reporter">The reporter.</param>
    /// <param name="problems">Receives configuration problems.</param>
    public static void Register(
        CompilationStartAnalysisContext start,
        RuleScope scope,
        ConventionConfiguration configuration,
        RuleReporter reporter,
        List<string> problems)
    {
        _ = problems;
        var assembly = start.Compilation.Assembly;
        var productProjects = new HashSet<string>(scope.Projects, StringComparer.Ordinal);
        var storeTypes = CollectStoreTypes(scope, configuration, assembly.Name);
        bool exposesToProductFriend = ExposesInternalsToProductAssembly(assembly, productProjects);
        var entryPointMethod = NormalizeIfPresent(start.Compilation.GetEntryPoint(start.CancellationToken));

        var state = new WiringGraphState(
            assembly,
            storeTypes,
            exposesToProductFriend,
            entryPointMethod,
            scope.EntryPoint,
            reporter);

        start.RegisterSymbolAction(
            state.ObserveSymbol,
            SymbolKind.NamedType,
            SymbolKind.Method,
            SymbolKind.Property,
            SymbolKind.Field,
            SymbolKind.Event);

        start.RegisterOperationAction(state.ObserveInvocation, OperationKind.Invocation);
        start.RegisterOperationAction(state.ObserveMethodReference, OperationKind.MethodReference);
        start.RegisterOperationAction(state.ObserveObjectCreation, OperationKind.ObjectCreation);
        start.RegisterOperationAction(state.ObserveNameOf, OperationKind.NameOf);
        start.RegisterCompilationEndAction(state.AnalyzeAtCompilationEnd);
    }

    private static HashSet<string> CollectStoreTypes(
        RuleScope scope,
        ConventionConfiguration configuration,
        string? assemblyName)
    {
        var storeTypes = new HashSet<string>(scope.List(StoreTypesList), StringComparer.Ordinal);
        foreach (var owner in scope.Owners)
        {
            storeTypes.Add(owner);
        }

        if (!string.IsNullOrEmpty(assemblyName)
            && configuration.ActiveFor(BfiCatalog.Bfi001, assemblyName!) is { } rawScope)
        {
            AddStoreRestrictionOwners(rawScope.Restrictions, storeTypes);
        }

        return storeTypes;
    }

    private static void AddStoreRestrictionOwners(
        ImmutableArray<Restriction> restrictions,
        HashSet<string> destination)
    {
        foreach (var restriction in restrictions)
        {
            AddOwners(restriction.Owners, destination);
        }
    }

    private static void AddOwners(ImmutableArray<string> owners, HashSet<string> destination)
    {
        foreach (var owner in owners)
        {
            destination.Add(owner);
        }
    }

    private static bool ExposesInternalsToProductAssembly(
        IAssemblySymbol assembly,
        HashSet<string> productProjects)
    {
        foreach (var attribute in assembly.GetAttributes())
        {
            if (attribute.AttributeClass is not { } attrClass
                || TypeNames.FullName(attrClass) != InternalsVisibleToFullName
                || !RoslynSymbols.TryGetConstructorArg(attribute, 0, out var arg)
                || arg.Value is not string rawTarget)
            {
                continue;
            }

            string targetName = ExtractFriendAssemblyName(rawTarget);
            if (!string.Equals(targetName, assembly.Name, StringComparison.Ordinal)
                && productProjects.Contains(targetName))
            {
                return true;
            }
        }

        return false;
    }

    private static string ExtractFriendAssemblyName(string rawTarget)
    {
        int comma = rawTarget.IndexOf(',');
        string trimmed = comma >= 0 ? rawTarget.Substring(0, comma) : rawTarget;
        return trimmed.Trim();
    }

    private static IMethodSymbol? NormalizeIfPresent(IMethodSymbol? method) =>
        method is null ? null : NormalizeMethod(method);

    private static IMethodSymbol NormalizeMethod(IMethodSymbol method)
    {
        var reduced = method.ReducedFrom ?? method;
        var definition = reduced.PartialDefinitionPart ?? reduced;
        return definition.OriginalDefinition;
    }

    private static AttributeData? FindAttributeBySimpleName(ISymbol symbol, string simpleName)
    {
        foreach (var attribute in symbol.GetAttributes())
        {
            if (attribute.AttributeClass?.Name == simpleName)
            {
                return attribute;
            }
        }

        return null;
    }

    private static bool TryReadTestSeamReason(AttributeData attribute, out string reason)
    {
        if (RoslynSymbols.TryGetConstructorArg(attribute, 0, out var ctorArg)
            && ctorArg.Value is string ctorReason
            && !string.IsNullOrWhiteSpace(ctorReason))
        {
            reason = ctorReason;
            return true;
        }

        if (RoslynSymbols.TryGetNamedArg(attribute, "Reason", out var namedArg)
            && namedArg.Value is string namedReason
            && !string.IsNullOrWhiteSpace(namedReason))
        {
            reason = namedReason;
            return true;
        }

        reason = string.Empty;
        return false;
    }

    private static bool IsGroupCommitLaneSymbol(ISymbol symbol)
    {
        for (var current = symbol.ContainingType; current is not null; current = current.ContainingType)
        {
            if (current.Name == "GroupCommitLane")
            {
                return true;
            }
        }

        return symbol switch
        {
            IMethodSymbol method => MentionsGroupCommitLane(method.ReturnType) || ParametersMentionGroupCommitLane(method.Parameters),
            IPropertySymbol property => MentionsGroupCommitLane(property.Type),
            IFieldSymbol field => MentionsGroupCommitLane(field.Type),
            _ => false,
        };
    }

    private static bool ParametersMentionGroupCommitLane(ImmutableArray<IParameterSymbol> parameters)
    {
        foreach (var parameter in parameters)
        {
            if (MentionsGroupCommitLane(parameter.Type))
            {
                return true;
            }
        }

        return false;
    }

    private static bool MentionsGroupCommitLane(ITypeSymbol? type) =>
        type is INamedTypeSymbol named && named.Name == "GroupCommitLane";

    private static bool IsRawNpgsqlCommandType(ITypeSymbol? type) =>
        type is INamedTypeSymbol named
        && TypeNames.FullName(named) is "Npgsql.NpgsqlCommand" or "Npgsql.NpgsqlBatch";

    private static bool IsLinkedOrGeneratedLocation(ISymbol symbol, string? assemblyName)
    {
        foreach (var syntaxRef in symbol.DeclaringSyntaxReferences)
        {
            string path = (syntaxRef.SyntaxTree.FilePath ?? string.Empty).Replace('\\', '/');
            if (IsLinkedOrGeneratedPath(path, assemblyName))
            {
                return true;
            }
        }

        return !RoslynSymbols.SourceLocationOrNone(symbol).IsInSource;
    }

    private static bool IsLinkedOrGeneratedPath(string path, string? assemblyName)
    {
        if (path.Length == 0)
        {
            return false;
        }

        if (path.StartsWith("../", StringComparison.Ordinal)
            || path.IndexOf("/../", StringComparison.Ordinal) >= 0
            || path.IndexOf("/src/Shared/", StringComparison.Ordinal) >= 0
            || path.StartsWith("src/Shared/", StringComparison.Ordinal)
            || path.IndexOf("Proof/ProofCatalog", StringComparison.Ordinal) >= 0
            || path.IndexOf("/Markers/ConventionMarkers.cs", StringComparison.Ordinal) >= 0
            || path.IndexOf("/obj/", StringComparison.Ordinal) >= 0
            || path.EndsWith(".g.cs", StringComparison.OrdinalIgnoreCase)
            || path.EndsWith(".g.i.cs", StringComparison.OrdinalIgnoreCase)
            || path.EndsWith(".designer.cs", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        return !string.IsNullOrEmpty(assemblyName)
            && path.IndexOf("/src/", StringComparison.Ordinal) >= 0
            && path.IndexOf("/src/" + assemblyName + "/", StringComparison.Ordinal) < 0;
    }

    private static bool ImplementsAnyInterfaceMember(IMethodSymbol method)
    {
        if (method.ExplicitInterfaceImplementations.Length > 0)
        {
            return true;
        }

        var containing = method.ContainingType;
        if (containing is null)
        {
            return false;
        }

        foreach (var iface in containing.AllInterfaces)
        {
            if (ImplementsMemberOfInterface(containing, iface, method))
            {
                return true;
            }
        }

        return false;
    }

    private static bool ImplementsMemberOfInterface(
        INamedTypeSymbol containing,
        INamedTypeSymbol iface,
        IMethodSymbol method)
    {
        foreach (var member in iface.GetMembers(method.Name))
        {
            if (member is IMethodSymbol ifaceMethod
                && SymbolEqualityComparer.Default.Equals(containing.FindImplementationForInterfaceMember(ifaceMethod), method))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasFrameworkRootAttribute(IMethodSymbol method)
    {
        foreach (var attr in method.GetAttributes())
        {
            string? name = attr.AttributeClass?.Name;
            if (name is "ModuleInitializerAttribute"
                or "UnmanagedCallersOnlyAttribute"
                or "JsonConstructorAttribute"
                or "JSInvokableAttribute")
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsDuckTypedCompilerProtocolMethod(IMethodSymbol method) =>
        (method.Name is "Dispose" or "DisposeAsync" or "GetEnumerator" or "MoveNext" or "MoveNextAsync"
            && method.Parameters.Length == 0)
        || (method.Name == "Deconstruct" && method.Parameters.Length > 0)
        || (method.Name == "TryGetValue" && IsUnionCaseAccessor(method));

    /// <summary>
    /// The C# compiler can lower a union pattern to TryGetValue(out TCase) without an invocation in the source.
    /// Match the case type to a public union constructor so unrelated lookup helpers still need a caller.
    /// </summary>
    private static bool IsUnionCaseAccessor(IMethodSymbol method)
    {
        if (method.IsStatic || method.IsGenericMethod || method.DeclaredAccessibility != Accessibility.Public
            || method.ReturnType.SpecialType != SpecialType.System_Boolean
            || method.Parameters.Length != 1 || method.Parameters[0].RefKind != RefKind.Out
            || method.ContainingType.TypeKind != TypeKind.Struct
            || FindAttributeBySimpleName(method.ContainingType, "UnionAttribute")?.AttributeClass is not { } marker
            || TypeNames.FullName(marker) != "System.Runtime.CompilerServices.UnionAttribute")
        {
            return false;
        }

        foreach (var constructor in method.ContainingType.InstanceConstructors)
        {
            if (constructor.DeclaredAccessibility == Accessibility.Public && constructor.Parameters.Length == 1
                && constructor.Parameters[0].RefKind == RefKind.None
                && SymbolEqualityComparer.Default.Equals(constructor.Parameters[0].Type, method.Parameters[0].Type))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsConventionHandlerMethod(IMethodSymbol method) =>
        method.DeclaredAccessibility == Accessibility.Public
        && method.Name is "Handle" or "HandleAsync" or "Consume" or "ConsumeAsync" or "Invoke" or "InvokeAsync";

    private static bool IsPrivateWithinTypeHierarchy(IMethodSymbol method)
    {
        if (method.DeclaredAccessibility == Accessibility.Private)
        {
            return true;
        }

        for (var current = method.ContainingType; current is not null; current = current.ContainingType)
        {
            if (current.DeclaredAccessibility == Accessibility.Private)
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsInternalWithinTypeHierarchy(IMethodSymbol method)
    {
        if (method.DeclaredAccessibility is Accessibility.Internal or Accessibility.ProtectedAndInternal)
        {
            return true;
        }

        for (var current = method.ContainingType; current is not null; current = current.ContainingType)
        {
            if (current.DeclaredAccessibility is Accessibility.Internal or Accessibility.ProtectedAndInternal)
            {
                return true;
            }
        }

        return false;
    }

    private static ISymbol? UnwrapEnclosingMember(ISymbol? symbol)
    {
        var current = symbol;
        while (current is IMethodSymbol { MethodKind: MethodKind.LocalFunction or MethodKind.AnonymousFunction })
        {
            current = current.ContainingSymbol;
        }

        return current;
    }

    private static string Place(ISymbol symbol) =>
        symbol is INamedTypeSymbol named
            ? TypeNames.FullName(named)
            : (symbol.ContainingType is null ? symbol.Name : TypeNames.FullName(symbol.ContainingType) + "." + symbol.Name);

    private readonly struct DirectedCall(IMethodSymbol caller, IMethodSymbol callee)
    {
        public IMethodSymbol Caller { get; } = caller;

        public IMethodSymbol Callee { get; } = callee;
    }

    private readonly struct TestSeamMethodSite(IMethodSymbol method, Location location)
    {
        public IMethodSymbol Method { get; } = method;

        public Location Location { get; } = location;
    }

    private sealed class WiringGraphState(
        IAssemblySymbol assembly,
        HashSet<string> storeTypes,
        bool exposesToProductFriend,
        IMethodSymbol? entryPointMethod,
        string entryPoint,
        RuleReporter reporter)
    {
        private readonly IAssemblySymbol assembly = assembly;
        private readonly HashSet<string> storeTypes = storeTypes;
        private readonly bool exposesToProductFriend = exposesToProductFriend;
        private readonly IMethodSymbol? entryPointMethod = entryPointMethod;
        private readonly string entryPoint = entryPoint;
        private readonly RuleReporter reporter = reporter;
        private readonly ConcurrentDictionary<IMethodSymbol, byte> candidates = new(SymbolEqualityComparer.Default);
        private readonly ConcurrentDictionary<IMethodSymbol, byte> roots = new(SymbolEqualityComparer.Default);
        private readonly ConcurrentDictionary<IMethodSymbol, byte> rawNpgsqlMethods = new(SymbolEqualityComparer.Default);
        private readonly ConcurrentBag<TestSeamMethodSite> testSeamMethods = new();
        private readonly ConcurrentBag<DirectedCall> edges = new();

        public void ObserveSymbol(SymbolAnalysisContext context)
        {
            var symbol = context.Symbol;
            if (symbol.IsImplicitlyDeclared)
            {
                return;
            }

            if (symbol is INamedTypeSymbol namedType)
            {
                this.ObserveDurablePositionCatalog(namedType);
                return;
            }

            bool hasValidTestSeam = this.ValidateTestSeamIfPresent(context, symbol);
            if (symbol is IMethodSymbol method)
            {
                this.ClassifyMethod(method, hasValidTestSeam);
            }
        }

        public void ObserveInvocation(OperationAnalysisContext context)
        {
            var invocation = (IInvocationOperation)context.Operation;
            var target = invocation.TargetMethod;
            if (IsRawNpgsqlCommandType(target.ContainingType))
            {
                this.MarkEnclosingRawNpgsql(context.ContainingSymbol);
            }

            this.RecordTargetReference(context.ContainingSymbol, target);
        }

        public void ObserveMethodReference(OperationAnalysisContext context)
        {
            var reference = (IMethodReferenceOperation)context.Operation;
            this.RecordTargetReference(context.ContainingSymbol, reference.Method);
        }

        public void ObserveObjectCreation(OperationAnalysisContext context)
        {
            var creation = (IObjectCreationOperation)context.Operation;
            if (IsRawNpgsqlCommandType(creation.Type))
            {
                this.MarkEnclosingRawNpgsql(context.ContainingSymbol);
            }
        }

        public void ObserveNameOf(OperationAnalysisContext context)
        {
            var nameOf = (INameOfOperation)context.Operation;
            if (nameOf.SemanticModel is not { } model)
            {
                return;
            }

            var memberGroup = model.GetMemberGroup(nameOf.Argument.Syntax, context.CancellationToken);
            foreach (var member in memberGroup)
            {
                if (member is IMethodSymbol method)
                {
                    this.RecordTargetReference(context.ContainingSymbol, method);
                }
            }
        }

        public void AnalyzeAtCompilationEnd(CompilationAnalysisContext context)
        {
            this.ReportRawNpgsqlTestSeams(context);
            if (this.candidates.IsEmpty)
            {
                return;
            }

            var adjacency = BuildAdjacency(this.edges);
            var visited = TraverseReachable(adjacency, this.roots.Keys, this.candidates);
            var unreachable = new List<IMethodSymbol>();
            foreach (var candidate in this.candidates.Keys)
            {
                if (!visited.Contains(candidate))
                {
                    unreachable.Add(candidate);
                }
            }

            unreachable.Sort(CompareByPlace);
            foreach (var dead in unreachable)
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.LiveProductionWiring,
                    RoslynSymbols.SourceLocationOrNone(dead),
                    "Unwired method '" + dead.Name + "'",
                    Place(dead),
                    this.entryPoint);
            }
        }

        private static int CompareByPlace(IMethodSymbol left, IMethodSymbol right) =>
            string.CompareOrdinal(Place(left), Place(right));

        private static Dictionary<IMethodSymbol, List<IMethodSymbol>> BuildAdjacency(ConcurrentBag<DirectedCall> edges)
        {
            var adjacency = new Dictionary<IMethodSymbol, List<IMethodSymbol>>(SymbolEqualityComparer.Default);
            foreach (var edge in edges)
            {
                if (!adjacency.TryGetValue(edge.Caller, out var list))
                {
                    list = new List<IMethodSymbol>();
                    adjacency[edge.Caller] = list;
                }

                list.Add(edge.Callee);
            }

            return adjacency;
        }

        private static HashSet<IMethodSymbol> TraverseReachable(
            Dictionary<IMethodSymbol, List<IMethodSymbol>> adjacency,
            IEnumerable<IMethodSymbol> explicitRoots,
            ConcurrentDictionary<IMethodSymbol, byte> candidates)
        {
            var visited = new HashSet<IMethodSymbol>(SymbolEqualityComparer.Default);
            var queue = new Queue<IMethodSymbol>();
            foreach (var root in explicitRoots)
            {
                if (visited.Add(root))
                {
                    queue.Enqueue(root);
                }
            }

            foreach (var caller in adjacency.Keys)
            {
                if (!candidates.ContainsKey(caller) && visited.Add(caller))
                {
                    queue.Enqueue(caller);
                }
            }

            while (queue.Count > 0)
            {
                var current = queue.Dequeue();
                if (adjacency.TryGetValue(current, out var targets))
                {
                    EnqueueUnvisited(targets, visited, queue);
                }
            }

            return visited;
        }

        private static void EnqueueUnvisited(
            List<IMethodSymbol> targets,
            HashSet<IMethodSymbol> visited,
            Queue<IMethodSymbol> queue)
        {
            foreach (var target in targets)
            {
                if (visited.Add(target))
                {
                    queue.Enqueue(target);
                }
            }
        }

        private void ReportRawNpgsqlTestSeams(CompilationAnalysisContext context)
        {
            foreach (var site in this.testSeamMethods)
            {
                if (!this.rawNpgsqlMethods.ContainsKey(site.Method))
                {
                    continue;
                }

                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.LiveProductionWiring,
                    site.Location,
                    "[TestSeam] on raw Npgsql persistence method '" + site.Method.Name + "'",
                    Place(site.Method),
                    this.entryPoint);
            }
        }

        private void MarkEnclosingRawNpgsql(ISymbol? containingSymbol)
        {
            if (UnwrapEnclosingMember(containingSymbol) is IMethodSymbol { MethodKind: MethodKind.Ordinary } method)
            {
                this.rawNpgsqlMethods.TryAdd(NormalizeMethod(method), 0);
            }
        }

        private void RecordTargetReference(ISymbol? containingSymbol, IMethodSymbol rawTarget)
        {
            if (!SymbolEqualityComparer.Default.Equals(rawTarget.ContainingAssembly, this.assembly))
            {
                return;
            }

            var target = NormalizeMethod(rawTarget);
            var caller = UnwrapEnclosingMember(containingSymbol);
            if (caller is IMethodSymbol { MethodKind: MethodKind.Ordinary } callerMethod)
            {
                var normalizedCaller = NormalizeMethod(callerMethod);
                if (!SymbolEqualityComparer.Default.Equals(normalizedCaller, target))
                {
                    this.edges.Add(new DirectedCall(normalizedCaller, target));
                }

                return;
            }

            this.roots.TryAdd(target, 0);
        }

        private void ObserveDurablePositionCatalog(INamedTypeSymbol type)
        {
            var catalogAttr = FindAttributeBySimpleName(type, DurablePositionCatalogAttributeName);
            if (catalogAttr is null
                || !RoslynSymbols.TryGetConstructorArg(catalogAttr, 0, out var arg)
                || arg.Value is not INamedTypeSymbol bindingsType)
            {
                return;
            }

            foreach (var member in type.GetMembers())
            {
                if (member is IFieldSymbol field)
                {
                    this.MarkDurablePositionBindings(bindingsType, field);
                }
            }
        }

        private void MarkDurablePositionBindings(INamedTypeSymbol bindingsType, IFieldSymbol field)
        {
            var posAttr = FindAttributeBySimpleName(field, DurablePositionAttributeName);
            if (posAttr is null)
            {
                return;
            }

            this.MarkNamedBindingMethod(bindingsType, posAttr, "Discovery");
            this.MarkNamedBindingMethod(bindingsType, posAttr, "Recovery");
        }

        private void MarkNamedBindingMethod(INamedTypeSymbol bindingsType, AttributeData attribute, string argName)
        {
            if (!RoslynSymbols.TryGetNamedArg(attribute, argName, out var arg)
                || arg.Value is not string methodName
                || string.IsNullOrWhiteSpace(methodName))
            {
                return;
            }

            foreach (var member in bindingsType.GetMembers(methodName))
            {
                if (member is IMethodSymbol method
                    && SymbolEqualityComparer.Default.Equals(method.ContainingAssembly, this.assembly))
                {
                    this.roots.TryAdd(NormalizeMethod(method), 0);
                }
            }
        }

        private bool ValidateTestSeamIfPresent(SymbolAnalysisContext context, ISymbol symbol)
        {
            var attr = FindAttributeBySimpleName(symbol, TestSeamAttributeName);
            if (attr is null)
            {
                return false;
            }

            var location = RoslynSymbols.SourceLocationOrNone(symbol);
            bool hasReason = TryReadTestSeamReason(attr, out _);
            if (!hasReason)
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.LiveProductionWiring,
                    location,
                    "[TestSeam] without non-empty Reason on '" + symbol.Name + "'",
                    Place(symbol),
                    this.entryPoint);
            }

            bool forbidden = TypeNames.EnclosingIn(symbol, this.storeTypes) is not null
                || FindAttributeBySimpleName(symbol, SingleRowStoreCommandAttributeName) is not null
                || IsGroupCommitLaneSymbol(symbol);
            if (forbidden)
            {
                this.reporter.Report(
                    context.ReportDiagnostic,
                    BfiCatalog.LiveProductionWiring,
                    location,
                    "[TestSeam] on store command or GroupCommitLane member '" + symbol.Name + "'",
                    Place(symbol),
                    this.entryPoint);
                return false;
            }

            if (symbol is IMethodSymbol { MethodKind: MethodKind.Ordinary } method)
            {
                this.testSeamMethods.Add(new TestSeamMethodSite(NormalizeMethod(method), location));
            }

            return hasReason;
        }

        private void ClassifyMethod(IMethodSymbol rawMethod, bool hasValidTestSeam)
        {
            if (rawMethod.MethodKind != MethodKind.Ordinary
                || rawMethod.AssociatedSymbol is not null
                || rawMethod.IsAbstract
                || rawMethod.IsExtern
                || rawMethod.PartialDefinitionPart is not null
                || (rawMethod.IsPartialDefinition && rawMethod.PartialImplementationPart is null))
            {
                return;
            }

            var method = NormalizeMethod(rawMethod);
            if (IsLinkedOrGeneratedLocation(rawMethod, this.assembly.Name))
            {
                return;
            }

            if (hasValidTestSeam
                || SymbolEqualityComparer.Default.Equals(method, this.entryPointMethod)
                || method.IsOverride
                || HasFrameworkRootAttribute(method)
                || IsDuckTypedCompilerProtocolMethod(method)
                || ImplementsAnyInterfaceMember(method))
            {
                this.roots.TryAdd(method, 0);
                return;
            }

            if (IsPrivateWithinTypeHierarchy(method))
            {
                this.candidates.TryAdd(method, 0);
                return;
            }

            if (!this.exposesToProductFriend
                && IsInternalWithinTypeHierarchy(method)
                && !IsConventionHandlerMethod(method))
            {
                this.candidates.TryAdd(method, 0);
                return;
            }

            this.roots.TryAdd(method, 0);
        }
    }
}
