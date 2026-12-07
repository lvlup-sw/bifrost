// -----------------------------------------------------------------------
// <copyright file="EquatableStepMonikerIndex.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Runtime.CompilerServices;

using Strategos.Generators.Diagnostics;
using Strategos.Generators.Helpers;
using Strategos.Generators.Models;

namespace Strategos.Generators.Import;

/// <summary>
/// Symbol-free, value-equatable descriptor of an accessible <c>IWorkflowStep&lt;TState&gt;</c>
/// candidate used by the JSON workflow import pipeline.
/// </summary>
/// <param name="SimpleName">Unqualified CLR type name matched against wire step monikers.</param>
/// <param name="NamespacedTypeName">Namespaced display name without <c>global::</c> prefix.</param>
/// <param name="FullyQualifiedDisplayName">Fully qualified display name including generic parameters for ambiguity diagnostics.</param>
/// <param name="Namespace">Containing namespace display string.</param>
/// <param name="StateTypeName">Inferred <c>TState</c> simple type name, if resolved.</param>
/// <param name="StateHasPhaseProperty">Whether <c>TState</c> exposes a public instance <c>Phase</c> property.</param>
/// <param name="OriginIdentity">Containing assembly and local/referenced origin discriminator preserving cross-assembly ambiguity detection.</param>
internal readonly record struct EquatableStepCandidate(
    string SimpleName,
    string NamespacedTypeName,
    string FullyQualifiedDisplayName,
    string Namespace,
    string? StateTypeName,
    bool StateHasPhaseProperty,
    string OriginIdentity);

/// <summary>
/// Outcome of resolving a wire step moniker against an <see cref="EquatableStepMonikerIndex"/>.
/// </summary>
internal readonly struct EquatableStepResolution
{
    private EquatableStepResolution(
        WireMonikerOutcome outcome,
        EquatableStepCandidate candidate,
        Diagnostic? diagnostic)
    {
        Outcome = outcome;
        Candidate = candidate;
        Diagnostic = diagnostic;
    }

    /// <summary>Gets the classification of this resolution.</summary>
    public WireMonikerOutcome Outcome { get; }

    /// <summary>Gets a value indicating whether the moniker bound to a single step candidate.</summary>
    public bool IsResolved => Outcome == WireMonikerOutcome.Resolved;

    /// <summary>Gets the bound candidate when <see cref="IsResolved"/> is <see langword="true"/>.</summary>
    public EquatableStepCandidate Candidate { get; }

    /// <summary>Gets the failure diagnostic when <see cref="IsResolved"/> is <see langword="false"/>.</summary>
    public Diagnostic? Diagnostic { get; }

    /// <summary>Creates a resolved moniker outcome.</summary>
    public static EquatableStepResolution Resolved(EquatableStepCandidate candidate) =>
        new(WireMonikerOutcome.Resolved, candidate, diagnostic: null);

    /// <summary>Creates an unresolvable moniker outcome.</summary>
    public static EquatableStepResolution Unresolved(Diagnostic diagnostic) =>
        new(WireMonikerOutcome.Unresolvable, default, diagnostic);

    /// <summary>Creates an ambiguous moniker outcome.</summary>
    public static EquatableStepResolution Ambiguous(Diagnostic diagnostic) =>
        new(WireMonikerOutcome.Ambiguous, default, diagnostic);
}

/// <summary>
/// Value-equatable step moniker lookup index extracted from incremental local syntax declarations
/// and cached referenced assembly symbols so <c>.workflow.json</c> bridging never depends on raw
/// <see cref="Compilation"/> instances.
/// </summary>
internal sealed class EquatableStepMonikerIndex : IEquatable<EquatableStepMonikerIndex>
{
    private const string WorkflowStepMetadataName = "Strategos.Abstractions.IWorkflowStep`1";

    private static readonly SymbolDisplayFormat NamespacedTypeFormat = new(
        globalNamespaceStyle: SymbolDisplayGlobalNamespaceStyle.Omitted,
        typeQualificationStyle: SymbolDisplayTypeQualificationStyle.NameAndContainingTypesAndNamespaces);

    private static readonly SymbolDisplayFormat FullyQualifiedNameFormat = new(
        globalNamespaceStyle: SymbolDisplayGlobalNamespaceStyle.Omitted,
        typeQualificationStyle: SymbolDisplayTypeQualificationStyle.NameAndContainingTypesAndNamespaces,
        genericsOptions: SymbolDisplayGenericsOptions.IncludeTypeParameters);

    private static readonly ConditionalWeakTable<SyntaxTree, LocalStepNodeMemo> LocalNodeMemoTable = new();
    private static readonly ConditionalWeakTable<IAssemblySymbol, INamedTypeSymbol[]> ReferencedAssemblySymbolCache = new();
    private static readonly object LastReferencedSync = new();
    private static ReferencedStepsCacheEntry? s_lastReferencedEntry;

    private readonly ImmutableArray<EquatableStepCandidate> _orderedCandidates;
    private readonly Dictionary<string, List<EquatableStepCandidate>> _byMoniker;
    private readonly int _hashCode;

    private EquatableStepMonikerIndex(
        ImmutableArray<EquatableStepCandidate> orderedCandidates,
        Dictionary<string, List<EquatableStepCandidate>> byMoniker,
        int hashCode)
    {
        _orderedCandidates = orderedCandidates;
        _byMoniker = byMoniker;
        _hashCode = hashCode;
    }

    /// <summary>Gets an empty <see cref="EquatableStepMonikerIndex"/>.</summary>
    public static EquatableStepMonikerIndex Empty { get; } = Create(
        ImmutableArray<EquatableStepCandidate>.Empty,
        EquatableArray<EquatableStepCandidate>.Empty);

    /// <summary>
    /// Syntactic predicate selecting only local type declarations that declare a base type or interface list.
    /// </summary>
    /// <param name="node">The syntax node to inspect.</param>
    /// <returns><see langword="true"/> when the node may declare a workflow step implementation.</returns>
    public static bool IsCandidateSyntaxNode(SyntaxNode node) =>
        node is TypeDeclarationSyntax { BaseList.Types.Count: > 0 } and not InterfaceDeclarationSyntax;

    /// <summary>
    /// Extracts a value-equatable <see cref="EquatableStepCandidate"/> for a local step declaration,
    /// memoized against the compilation's declaration skeleton fingerprint.
    /// </summary>
    /// <param name="context">The generator syntax context.</param>
    /// <param name="ct">The cancellation token.</param>
    /// <returns>The extracted step candidate, or <see langword="null"/> if not an accessible step.</returns>
    public static EquatableStepCandidate? TryExtractLocalCandidate(GeneratorSyntaxContext context, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var compilation = context.SemanticModel.Compilation;
        var stamp = CompilationDeclarationFingerprint.GetStamp(compilation);
        var memo = LocalNodeMemoTable.GetOrCreateValue(context.Node.SyntaxTree);
        if (memo.TryGet(context.Node.Span, stamp, compilation, out var cached))
        {
            return cached;
        }

        EquatableStepCandidate? extracted = null;
        ImmutableArray<SyntaxTree> declaringTrees;
        if (context.Node is TypeDeclarationSyntax typeDecl
            && context.SemanticModel.GetDeclaredSymbol(typeDecl, ct) is INamedTypeSymbol symbol)
        {
            declaringTrees = CompilationDeclarationFingerprint.GetDeclaringTrees(symbol, context.Node.SyntaxTree);
            if (symbol.TypeKind != TypeKind.Interface
                && IsPrimaryCandidateSyntaxDeclaration(symbol, context.Node, ct)
                && ImplementsWorkflowStep(symbol)
                && compilation.IsSymbolAccessibleWithin(symbol, compilation.Assembly))
            {
                extracted = CreateCandidate(symbol, BuildLocalOriginIdentity(symbol.ContainingAssembly));
            }
        }
        else
        {
            declaringTrees = ImmutableArray.Create(context.Node.SyntaxTree);
        }

        memo.Store(context.Node.Span, stamp, declaringTrees, extracted);
        return extracted;
    }

    /// <summary>
    /// Extracts accessible workflow step candidates from referenced assemblies, memoized by
    /// compilation assembly name and external reference set.
    /// </summary>
    /// <param name="compilation">The active compilation.</param>
    /// <param name="ct">The cancellation token.</param>
    /// <returns>Value-equatable array of referenced step candidates.</returns>
    public static EquatableArray<EquatableStepCandidate> GetReferencedSteps(
        Compilation compilation,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var stamp = CompilationDeclarationFingerprint.GetStamp(compilation);

        lock (LastReferencedSync)
        {
            if (s_lastReferencedEntry is { } entry && entry.Stamp.ReferencesEqual(stamp))
            {
                return entry.Steps;
            }
        }

        var eligibility = new Dictionary<IAssemblySymbol, bool>(SymbolEqualityComparer.Default);
        var visiting = new HashSet<IAssemblySymbol>(SymbolEqualityComparer.Default);
        List<EquatableStepCandidate>? list = null;
        var referencedAssemblies = compilation.SourceModule.ReferencedAssemblySymbols;

        for (var refIndex = 0; refIndex < referencedAssemblies.Length; refIndex++)
        {
            ct.ThrowIfCancellationRequested();
            var referenced = referencedAssemblies[refIndex];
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

            var refSteps = ReferencedAssemblySymbolCache.GetValue(
                referenced,
                static asm => CollectAssemblySteps(asm));
            if (refSteps.Length == 0)
            {
                continue;
            }

            var originIdentity = BuildReferencedOriginIdentity(referenced, refIndex);
            for (var i = 0; i < refSteps.Length; i++)
            {
                var type = refSteps[i];
                if (compilation.IsSymbolAccessibleWithin(type, compilation.Assembly))
                {
                    (list ??= new List<EquatableStepCandidate>()).Add(CreateCandidate(type, originIdentity));
                }
            }
        }

        EquatableArray<EquatableStepCandidate> result;
        if (list is null || list.Count == 0)
        {
            result = EquatableArray<EquatableStepCandidate>.Empty;
        }
        else
        {
            list.Sort(CompareCandidates);
            result = EquatableArray<EquatableStepCandidate>.FromList(list);
        }

        lock (LastReferencedSync)
        {
            s_lastReferencedEntry = new ReferencedStepsCacheEntry(stamp, result);
        }

        return result;
    }

    /// <summary>
    /// Builds an <see cref="EquatableStepMonikerIndex"/> directly from a <see cref="Compilation"/>
    /// for direct unit-test callers of <see cref="WireToModelBridge.Bridge(Strategos.Contracts.Generated.WorkflowDefinitionV1, Compilation, string, CancellationToken)"/>.
    /// </summary>
    /// <param name="compilation">The compilation to index.</param>
    /// <param name="ct">The cancellation token.</param>
    /// <returns>The populated moniker index.</returns>
    public static EquatableStepMonikerIndex FromCompilation(Compilation compilation, CancellationToken ct)
    {
        var local = new List<EquatableStepCandidate>();
        var localOriginIdentity = BuildLocalOriginIdentity(compilation.Assembly);
        var stack = new Stack<INamespaceOrTypeSymbol>(64);
        stack.Push(compilation.Assembly.GlobalNamespace);
        while (stack.Count > 0)
        {
            ct.ThrowIfCancellationRequested();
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
                        local.Add(CreateCandidate(type, localOriginIdentity));
                    }

                    break;
            }
        }

        var referenced = GetReferencedSteps(compilation, ct);
        return Create(local.ToImmutableArray(), referenced);
    }

    /// <summary>
    /// Combines local and referenced step candidates into a canonical, sorted <see cref="EquatableStepMonikerIndex"/>.
    /// </summary>
    /// <param name="localCandidates">Candidates declared in source trees.</param>
    /// <param name="referencedCandidates">Candidates declared in referenced assemblies.</param>
    /// <returns>A canonical <see cref="EquatableStepMonikerIndex"/>.</returns>
    public static EquatableStepMonikerIndex Create(
        ImmutableArray<EquatableStepCandidate> localCandidates,
        EquatableArray<EquatableStepCandidate> referencedCandidates)
    {
        var refArray = referencedCandidates.AsImmutableArray();
        var total = (localCandidates.IsDefault ? 0 : localCandidates.Length) + refArray.Length;
        if (total == 0)
        {
            return new EquatableStepMonikerIndex(
                ImmutableArray<EquatableStepCandidate>.Empty,
                new Dictionary<string, List<EquatableStepCandidate>>(0, StringComparer.Ordinal),
                0);
        }

        var combined = new EquatableStepCandidate[total];
        var offset = 0;
        if (!localCandidates.IsDefaultOrEmpty)
        {
            localCandidates.CopyTo(combined, 0);
            offset = localCandidates.Length;
        }

        if (!refArray.IsEmpty)
        {
            refArray.CopyTo(combined, offset);
        }

        Array.Sort(combined, CompareCandidates);

        var byMoniker = new Dictionary<string, List<EquatableStepCandidate>>(combined.Length, StringComparer.Ordinal);
        var builder = ImmutableArray.CreateBuilder<EquatableStepCandidate>(combined.Length);
        var hash = 17;
        unchecked
        {
            for (var i = 0; i < combined.Length; i++)
            {
                var item = combined[i];
                if (i > 0 && item.Equals(combined[i - 1]))
                {
                    continue;
                }

                builder.Add(item);
                hash = (hash * 31) + item.GetHashCode();

                if (!byMoniker.TryGetValue(item.SimpleName, out var bucket))
                {
                    bucket = new List<EquatableStepCandidate>(1);
                    byMoniker.Add(item.SimpleName, bucket);
                }

                bucket.Add(item);
            }
        }

        return new EquatableStepMonikerIndex(builder.ToImmutable(), byMoniker, hash);
    }

    /// <summary>
    /// Resolves <paramref name="moniker"/> against this index, producing the exact same diagnostics
    /// as <see cref="WireMonikerResolver.Resolve"/> on miss or ambiguity.
    /// </summary>
    /// <param name="moniker">The wire simple-name step moniker.</param>
    /// <param name="jsonFilePath">The JSON workflow path for diagnostic reporting.</param>
    /// <returns>The resolution outcome.</returns>
    public EquatableStepResolution Resolve(string moniker, string jsonFilePath)
    {
        if (string.IsNullOrEmpty(moniker))
        {
            return EquatableStepResolution.Unresolved(Diagnostic.Create(
                WorkflowDiagnostics.UnresolvableStepMoniker,
                Location.None,
                jsonFilePath,
                moniker ?? string.Empty));
        }

        if (!_byMoniker.TryGetValue(moniker, out var candidates) || candidates.Count == 0)
        {
            return EquatableStepResolution.Unresolved(Diagnostic.Create(
                WorkflowDiagnostics.UnresolvableStepMoniker,
                Location.None,
                jsonFilePath,
                moniker));
        }

        if (candidates.Count == 1)
        {
            return EquatableStepResolution.Resolved(candidates[0]);
        }

        var names = new string[candidates.Count];
        for (var i = 0; i < candidates.Count; i++)
        {
            names[i] = candidates[i].FullyQualifiedDisplayName;
        }

        Array.Sort(names, StringComparer.Ordinal);
        var listed = string.Join(", ", names);

        return EquatableStepResolution.Ambiguous(Diagnostic.Create(
            WorkflowDiagnostics.AmbiguousStepMoniker,
            Location.None,
            jsonFilePath,
            moniker,
            listed));
    }

    /// <inheritdoc />
    public bool Equals(EquatableStepMonikerIndex? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (other is null
            || _hashCode != other._hashCode
            || _orderedCandidates.Length != other._orderedCandidates.Length)
        {
            return false;
        }

        for (var i = 0; i < _orderedCandidates.Length; i++)
        {
            if (!_orderedCandidates[i].Equals(other._orderedCandidates[i]))
            {
                return false;
            }
        }

        return true;
    }

    /// <inheritdoc />
    public override bool Equals(object? obj) =>
        obj is EquatableStepMonikerIndex other && Equals(other);

    /// <inheritdoc />
    public override int GetHashCode() => _hashCode;

    private static int CompareCandidates(EquatableStepCandidate left, EquatableStepCandidate right)
    {
        var cmp = string.CompareOrdinal(left.SimpleName, right.SimpleName);
        if (cmp != 0)
        {
            return cmp;
        }

        cmp = string.CompareOrdinal(left.FullyQualifiedDisplayName, right.FullyQualifiedDisplayName);
        if (cmp != 0)
        {
            return cmp;
        }

        return string.CompareOrdinal(left.OriginIdentity, right.OriginIdentity);
    }

    private static bool IsPrimaryCandidateSyntaxDeclaration(
        INamedTypeSymbol symbol,
        SyntaxNode node,
        CancellationToken ct)
    {
        var refs = symbol.DeclaringSyntaxReferences;
        if (refs.Length <= 1)
        {
            return true;
        }

        for (var i = 0; i < refs.Length; i++)
        {
            var syntaxRef = refs[i];
            if (!IsCandidateSyntaxNode(syntaxRef.GetSyntax(ct)))
            {
                continue;
            }

            return ReferenceEquals(syntaxRef.SyntaxTree, node.SyntaxTree) && syntaxRef.Span == node.Span;
        }

        return false;
    }

    private static string BuildLocalOriginIdentity(IAssemblySymbol assembly) =>
        "local:" + assembly.Identity;

    private static string BuildReferencedOriginIdentity(IAssemblySymbol assembly, int referenceSlot) =>
        "ref:" + referenceSlot.ToString(System.Globalization.CultureInfo.InvariantCulture) + ":" + assembly.Identity;

    private static EquatableStepCandidate CreateCandidate(INamedTypeSymbol symbol, string originIdentity)
    {
        var ns = symbol.ContainingNamespace?.ToDisplayString() ?? string.Empty;
        var stateSymbol = GetWorkflowStateType(symbol);
        var stateTypeName = stateSymbol?.Name;
        var stateHasPhase = stateSymbol is not null && HasPublicPhaseProperty(stateSymbol);

        return new EquatableStepCandidate(
            SimpleName: symbol.Name,
            NamespacedTypeName: symbol.ToDisplayString(NamespacedTypeFormat),
            FullyQualifiedDisplayName: symbol.ToDisplayString(FullyQualifiedNameFormat),
            Namespace: ns,
            StateTypeName: stateTypeName,
            StateHasPhaseProperty: stateHasPhase,
            OriginIdentity: originIdentity);
    }

    private static INamedTypeSymbol? GetWorkflowStateType(INamedTypeSymbol stepSymbol)
    {
        foreach (var iface in stepSymbol.AllInterfaces)
        {
            if (IsWorkflowStepInterface(iface))
            {
                return iface.TypeArguments.Length == 1
                    ? iface.TypeArguments[0] as INamedTypeSymbol
                    : null;
            }
        }

        return null;
    }

    private static bool HasPublicPhaseProperty(INamedTypeSymbol stateSymbol)
    {
        for (var current = stateSymbol; current is not null; current = current.BaseType)
        {
            foreach (var member in current.GetMembers("Phase"))
            {
                if (member is IPropertySymbol { IsStatic: false, DeclaredAccessibility: Accessibility.Public })
                {
                    return true;
                }
            }
        }

        return false;
    }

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

    private static bool IsWorkflowStepInterface(INamedTypeSymbol iface)
    {
        if (!iface.IsGenericType)
        {
            return false;
        }

        var original = iface.OriginalDefinition;
        return string.Equals(original.MetadataName, "IWorkflowStep`1", StringComparison.Ordinal)
            && original.ContainingNamespace is
            {
                Name: "Abstractions",
                ContainingNamespace: { Name: "Strategos", ContainingNamespace.IsGlobalNamespace: true },
            };
    }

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

    private sealed record ReferencedStepsCacheEntry(
        CompilationDeclarationStamp Stamp,
        EquatableArray<EquatableStepCandidate> Steps);

    private sealed class LocalStepNodeMemo
    {
        private readonly object _sync = new();
        private Dictionary<TextSpan, (CompilationDeclarationStamp Stamp, ImmutableArray<SyntaxTree> DeclaringTrees, EquatableStepCandidate? Candidate)>? _entries;

        public bool TryGet(
            TextSpan span,
            CompilationDeclarationStamp stamp,
            Compilation compilation,
            out EquatableStepCandidate? candidate)
        {
            lock (_sync)
            {
                if (_entries is not null
                    && _entries.TryGetValue(span, out var entry)
                    && entry.Stamp.Equals(stamp)
                    && CompilationDeclarationFingerprint.ContainsAllTrees(compilation, entry.DeclaringTrees))
                {
                    candidate = entry.Candidate;
                    return true;
                }
            }

            candidate = null;
            return false;
        }

        public void Store(
            TextSpan span,
            CompilationDeclarationStamp stamp,
            ImmutableArray<SyntaxTree> declaringTrees,
            EquatableStepCandidate? candidate)
        {
            lock (_sync)
            {
                _entries ??= new Dictionary<TextSpan, (CompilationDeclarationStamp, ImmutableArray<SyntaxTree>, EquatableStepCandidate?)>(2);
                _entries[span] = (stamp, declaringTrees, candidate);
            }
        }
    }
}
