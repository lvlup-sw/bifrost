// -----------------------------------------------------------------------
// <copyright file="WireMonikerResolver.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Runtime.CompilerServices;

using Strategos.Generators.Diagnostics;

namespace Strategos.Generators.Import;

// =============================================================================
// DR-13 (#100) — wire-moniker → CLR step-type resolution.
//
// The JSON import wire IR carries step types as plain simple-name string
// monikers (INV-8; see WireDtos). This resolver is the ONLY place those
// monikers are turned into a compile-time type identity: it resolves a moniker
// to exactly one accessible INamedTypeSymbol implementing the workflow-step
// contract (Strategos.Abstractions.IWorkflowStep<TState>) against the
// compilation symbol table, and surfaces a STABLE diagnostic for the two ways a
// moniker can fail to bind — no candidate (unresolvable) or 2+ candidates
// (ambiguous).
//
// INV-8: resolution CONSUMES the moniker string and yields a Roslyn symbol
// (a compile-time INamedTypeSymbol) — never a CLR System.Type, and nothing is
// written back onto the wire DTO. The moniker field on the DTO stays a string.
// =============================================================================

/// <summary>
/// Resolves a wire simple-name step moniker to exactly one accessible
/// <see cref="INamedTypeSymbol"/> implementing the workflow-step contract, against a
/// <see cref="Compilation"/>'s symbol table.
/// </summary>
internal static class WireMonikerResolver
{
    private const string WorkflowStepMetadataName = "Strategos.Abstractions.IWorkflowStep`1";

    private static readonly ConditionalWeakTable<Compilation, StepMonikerIndex> IndexCache = new();
    private static readonly ConditionalWeakTable<IAssemblySymbol, INamedTypeSymbol[]> ReferencedAssemblyStepCache = new();

    /// <summary>
    /// Deterministic, human-readable fully-qualified name format for candidate listing — namespace
    /// and containing types, no <c>global::</c> prefix. Ordering the display strings ordinally makes
    /// the ambiguity diagnostic stable regardless of symbol-table enumeration order.
    /// </summary>
    private static readonly SymbolDisplayFormat FullyQualifiedName = new SymbolDisplayFormat(
        globalNamespaceStyle: SymbolDisplayGlobalNamespaceStyle.Omitted,
        typeQualificationStyle: SymbolDisplayTypeQualificationStyle.NameAndContainingTypesAndNamespaces,
        genericsOptions: SymbolDisplayGenericsOptions.IncludeTypeParameters);

    /// <summary>
    /// Resolves <paramref name="moniker"/> against <paramref name="compilation"/>.
    /// </summary>
    /// <param name="compilation">The compilation whose symbol table is searched.</param>
    /// <param name="moniker">The wire simple-name step moniker to resolve.</param>
    /// <param name="jsonFilePath">The import file path, threaded into the failure diagnostics.</param>
    /// <returns>
    /// A <see cref="WireMonikerResolution"/>: resolved (carrying the single symbol), unresolvable, or
    /// ambiguous (each failure carrying the stable diagnostic). The moniker is consumed as a string;
    /// no CLR <see cref="System.Type"/> is produced (INV-8).
    /// </returns>
    public static WireMonikerResolution Resolve(
        Compilation compilation,
        string moniker,
        string jsonFilePath)
    {
        if (compilation is null)
        {
            throw new ArgumentNullException(nameof(compilation));
        }

        if (string.IsNullOrEmpty(moniker))
        {
            return WireMonikerResolution.Unresolved(Diagnostic.Create(
                WorkflowDiagnostics.UnresolvableStepMoniker,
                Location.None,
                jsonFilePath,
                moniker ?? string.Empty));
        }

        var index = IndexCache.GetValue(compilation, static c => StepMonikerIndex.Build(c));
        if (!index.TryGetCandidates(moniker, out var candidates) || candidates.Count == 0)
        {
            return WireMonikerResolution.Unresolved(Diagnostic.Create(
                WorkflowDiagnostics.UnresolvableStepMoniker,
                Location.None,
                jsonFilePath,
                moniker));
        }

        if (candidates.Count == 1)
        {
            return WireMonikerResolution.Resolved(candidates[0]);
        }

        var names = new string[candidates.Count];
        for (var i = 0; i < candidates.Count; i++)
        {
            names[i] = candidates[i].ToDisplayString(FullyQualifiedName);
        }

        Array.Sort(names, StringComparer.Ordinal);
        var listed = string.Join(", ", names);

        return WireMonikerResolution.Ambiguous(Diagnostic.Create(
            WorkflowDiagnostics.AmbiguousStepMoniker,
            Location.None,
            jsonFilePath,
            moniker,
            listed));
    }

    /// <summary>
    /// Determines whether <paramref name="type"/> implements
    /// <c>Strategos.Abstractions.IWorkflowStep&lt;TState&gt;</c> (any state type argument).
    /// </summary>
    private static bool ImplementsWorkflowStep(INamedTypeSymbol type)
    {
        if (type.Interfaces.IsEmpty
            && (type.BaseType is null
                || type.BaseType.SpecialType is SpecialType.System_Object
                    or SpecialType.System_ValueType
                    or SpecialType.System_Enum))
        {
            return false;
        }

        foreach (var iface in type.AllInterfaces)
        {
            if (IsWorkflowStepInterface(iface))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Determines whether <paramref name="iface"/> is the generic
    /// <c>Strategos.Abstractions.IWorkflowStep&lt;&gt;</c> interface, matched on its open definition's
    /// metadata name + containing namespace (robust to display formatting).
    /// </summary>
    private static bool IsWorkflowStepInterface(INamedTypeSymbol iface)
    {
        if (!iface.IsGenericType)
        {
            return false;
        }

        var original = iface.OriginalDefinition;
        return string.Equals(original.MetadataName, "IWorkflowStep`1", StringComparison.Ordinal)
            && original.ContainingNamespace is { Name: "Abstractions", ContainingNamespace: { Name: "Strategos", ContainingNamespace.IsGlobalNamespace: true } };
    }

    private sealed class StepMonikerIndex
    {
        private readonly Dictionary<string, List<INamedTypeSymbol>> _byMoniker;

        private StepMonikerIndex(Dictionary<string, List<INamedTypeSymbol>> byMoniker)
        {
            _byMoniker = byMoniker;
        }

        public static StepMonikerIndex Build(Compilation compilation)
        {
            var byMoniker = new Dictionary<string, List<INamedTypeSymbol>>(StringComparer.Ordinal);
            var stack = new Stack<INamespaceOrTypeSymbol>(64);

            CollectFromNamespace(compilation, compilation.Assembly.GlobalNamespace, stack, byMoniker);

            var eligibility = new Dictionary<IAssemblySymbol, bool>(SymbolEqualityComparer.Default);
            var visiting = new HashSet<IAssemblySymbol>(SymbolEqualityComparer.Default);
            foreach (var referenced in compilation.SourceModule.ReferencedAssemblySymbols)
            {
                var metadataRef = compilation.GetMetadataReference(referenced);
                if (metadataRef is not null
                    && !metadataRef.Properties.Aliases.IsDefaultOrEmpty
                    && !metadataRef.Properties.Aliases.Contains("global", StringComparer.Ordinal))
                {
                    continue;
                }

                if (!MayContainWorkflowSteps(referenced, eligibility, visiting))
                {
                    continue;
                }

                var refSteps = ReferencedAssemblyStepCache.GetValue(
                    referenced,
                    static asm => CollectAssemblySteps(asm));
                for (var i = 0; i < refSteps.Length; i++)
                {
                    var type = refSteps[i];
                    if (compilation.IsSymbolAccessibleWithin(type, compilation.Assembly))
                    {
                        AddCandidate(byMoniker, type);
                    }
                }
            }

            return new StepMonikerIndex(byMoniker);
        }

        public bool TryGetCandidates(string moniker, out List<INamedTypeSymbol> candidates) =>
            _byMoniker.TryGetValue(moniker, out candidates!);

        private static INamedTypeSymbol[] CollectAssemblySteps(IAssemblySymbol assembly)
        {
            List<INamedTypeSymbol>? steps = null;
            var stack = new Stack<INamespaceOrTypeSymbol>(64);
            stack.Push(assembly.GlobalNamespace);
            while (stack.Count > 0)
            {
                var current = stack.Pop();
                switch (current)
                {
                    case INamespaceSymbol ns:
                        foreach (var member in ns.GetMembers())
                        {
                            stack.Push(member);
                        }

                        break;

                    case INamedTypeSymbol type:
                        foreach (var nested in type.GetTypeMembers())
                        {
                            stack.Push(nested);
                        }

                        if (type.TypeKind != TypeKind.Interface && ImplementsWorkflowStep(type))
                        {
                            (steps ??= new List<INamedTypeSymbol>()).Add(type);
                        }

                        break;
                }
            }

            return steps is null ? Array.Empty<INamedTypeSymbol>() : steps.ToArray();
        }

        private static void AddCandidate(Dictionary<string, List<INamedTypeSymbol>> byMoniker, INamedTypeSymbol type)
        {
            if (!byMoniker.TryGetValue(type.Name, out var list))
            {
                list = new List<INamedTypeSymbol>(1);
                byMoniker.Add(type.Name, list);
            }

            list.Add(type);
        }

        private static bool MayContainWorkflowSteps(
            IAssemblySymbol assembly,
            Dictionary<IAssemblySymbol, bool> memo,
            HashSet<IAssemblySymbol> visiting)
        {
            if (memo.TryGetValue(assembly, out var cached))
            {
                return cached;
            }

            if (!visiting.Add(assembly))
            {
                return false;
            }

            var result = assembly.GetTypeByMetadataName(WorkflowStepMetadataName) is not null;
            if (!result)
            {
                foreach (var module in assembly.Modules)
                {
                    foreach (var dep in module.ReferencedAssemblySymbols)
                    {
                        if (MayContainWorkflowSteps(dep, memo, visiting))
                        {
                            result = true;
                            break;
                        }
                    }

                    if (result)
                    {
                        break;
                    }
                }
            }

            visiting.Remove(assembly);
            memo[assembly] = result;
            return result;
        }

        private static void CollectFromNamespace(
            Compilation compilation,
            INamespaceSymbol root,
            Stack<INamespaceOrTypeSymbol> stack,
            Dictionary<string, List<INamedTypeSymbol>> byMoniker)
        {
            stack.Push(root);
            while (stack.Count > 0)
            {
                var current = stack.Pop();
                switch (current)
                {
                    case INamespaceSymbol ns:
                        foreach (var member in ns.GetMembers())
                        {
                            stack.Push(member);
                        }

                        break;

                    case INamedTypeSymbol type:
                        foreach (var nested in type.GetTypeMembers())
                        {
                            stack.Push(nested);
                        }

                        if (type.TypeKind != TypeKind.Interface
                            && ImplementsWorkflowStep(type)
                            && compilation.IsSymbolAccessibleWithin(type, compilation.Assembly))
                        {
                            AddCandidate(byMoniker, type);
                        }

                        break;
                }
            }
        }
    }
}

/// <summary>
/// The outcome of resolving a wire step moniker (DR-13).
/// </summary>
internal enum WireMonikerOutcome
{
    /// <summary>The moniker bound to exactly one accessible step type.</summary>
    Resolved,

    /// <summary>The moniker bound to no accessible step type.</summary>
    Unresolvable,

    /// <summary>The moniker bound to two or more accessible step types sharing the simple name.</summary>
    Ambiguous,
}

/// <summary>
/// The result of <see cref="WireMonikerResolver.Resolve"/>: either a single resolved symbol, or a
/// failure carrying the stable diagnostic.
/// </summary>
/// <remarks>
/// INV-8: the resolved identity is a Roslyn <see cref="INamedTypeSymbol"/> (a compile-time symbol),
/// never a CLR <see cref="System.Type"/>. This type intentionally exposes no <see cref="System.Type"/>
/// member so a CLR type cannot leak back into contract state through the resolver.
/// </remarks>
internal sealed class WireMonikerResolution
{
    private WireMonikerResolution(
        WireMonikerOutcome outcome,
        INamedTypeSymbol? symbol,
        Diagnostic? diagnostic)
    {
        this.Outcome = outcome;
        this.Symbol = symbol;
        this.Diagnostic = diagnostic;
    }

    /// <summary>Gets the classification of this resolution.</summary>
    public WireMonikerOutcome Outcome { get; }

    /// <summary>Gets a value indicating whether the moniker bound to exactly one step type.</summary>
    public bool IsResolved => this.Outcome == WireMonikerOutcome.Resolved;

    /// <summary>
    /// Gets the resolved step type symbol when <see cref="IsResolved"/> is <see langword="true"/>;
    /// otherwise <see langword="null"/>.
    /// </summary>
    public INamedTypeSymbol? Symbol { get; }

    /// <summary>
    /// Gets the stable failure diagnostic when the moniker did not bind to exactly one type;
    /// otherwise <see langword="null"/>.
    /// </summary>
    public Diagnostic? Diagnostic { get; }

    /// <summary>Creates a resolved result carrying the single bound symbol.</summary>
    public static WireMonikerResolution Resolved(INamedTypeSymbol symbol) =>
        new WireMonikerResolution(WireMonikerOutcome.Resolved, symbol, diagnostic: null);

    /// <summary>Creates an unresolvable result carrying the miss diagnostic.</summary>
    public static WireMonikerResolution Unresolved(Diagnostic diagnostic) =>
        new WireMonikerResolution(WireMonikerOutcome.Unresolvable, symbol: null, diagnostic);

    /// <summary>Creates an ambiguous result carrying the ambiguity diagnostic.</summary>
    public static WireMonikerResolution Ambiguous(Diagnostic diagnostic) =>
        new WireMonikerResolution(WireMonikerOutcome.Ambiguous, symbol: null, diagnostic);
}
