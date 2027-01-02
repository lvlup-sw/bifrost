// -----------------------------------------------------------------------
// <copyright file="EquatableOntologyProofInputs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Runtime.CompilerServices;

using Bifrost.Analyzers.Proof;
using Bifrost.Generators.Helpers;

namespace Bifrost.Generators.Proof;

/// <summary>
/// Value-equatable, symbol-free snapshot of local ontology action contracts, authority lattices,
/// and referenced proof catalogs consumed by <see cref="WorkflowBindingProofAnalyzer"/> and
/// <see cref="ProofCatalogExport"/> without propagating raw <see cref="Compilation"/> instances
/// into the incremental proof output step.
/// </summary>
internal sealed class EquatableOntologyProofInputs : IEquatable<EquatableOntologyProofInputs>
{
    private const int MaxAssemblyMemoEntries = 128;
    private static readonly object MemoSync = new();
    private static readonly Dictionary<(string AssemblyName, ulong ReferenceHash), LocalCatalogMemoEntry> s_localCatalogByAssembly = new();
    private static readonly Queue<(string AssemblyName, ulong ReferenceHash)> s_localCatalogOrder = new();
    private static readonly Dictionary<(string AssemblyName, ulong ReferenceHash), ReferencedCatalogMemoEntry> s_referencedCatalogsByAssembly = new();
    private static readonly Queue<(string AssemblyName, ulong ReferenceHash)> s_referencedCatalogOrder = new();
    private static OntologyActionCatalog? s_emptyCatalog;

    private readonly int _hashCode;

    private EquatableOntologyProofInputs(
        bool isActive,
        string assemblyName,
        bool hasOntologySyntax,
        OntologyActionCatalog localCatalog,
        ImmutableArray<ReferencedProofCatalogEntry> referencedCatalogs,
        Compilation? faultInjectionCompilation,
        int hashCode)
    {
        IsActive = isActive;
        AssemblyName = assemblyName;
        HasOntologySyntax = hasOntologySyntax;
        LocalCatalog = localCatalog;
        ReferencedCatalogs = referencedCatalogs;
        FaultInjectionCompilation = faultInjectionCompilation;
        _hashCode = hashCode;
    }

    /// <summary>Gets the singleton inactive snapshot representing a compilation with nothing to prove or export.</summary>
    public static EquatableOntologyProofInputs Inactive { get; } = new(
        isActive: false,
        assemblyName: string.Empty,
        hasOntologySyntax: false,
        localCatalog: null!,
        referencedCatalogs: ImmutableArray<ReferencedProofCatalogEntry>.Empty,
        faultInjectionCompilation: null,
        hashCode: 0);

    /// <summary>Gets a value indicating whether proof analysis should execute.</summary>
    public bool IsActive { get; }

    /// <summary>Gets the compilation assembly name.</summary>
    public string AssemblyName { get; }

    /// <summary>Gets a value indicating whether local ontology syntax candidates were present.</summary>
    public bool HasOntologySyntax { get; }

    /// <summary>Gets the local <see cref="OntologyActionCatalog"/> snapshot.</summary>
    public OntologyActionCatalog LocalCatalog { get; }

    /// <summary>Gets the referenced assemblies' parsed proof catalogs.</summary>
    public ImmutableArray<ReferencedProofCatalogEntry> ReferencedCatalogs { get; }

    /// <summary>Gets the live compilation only when <see cref="WorkflowBindingProofAnalyzer.ProofFaultInjection"/> is active.</summary>
    public Compilation? FaultInjectionCompilation { get; }

    /// <summary>
    /// Extracts a value-equatable <see cref="EquatableOntologyProofInputs"/> snapshot, short-circuiting
    /// and memoizing against the compilation declaration fingerprint so unrelated C# edits keep
    /// <c>workflowProofInput</c> cached.
    /// </summary>
    /// <param name="compilation">The active compilation.</param>
    /// <param name="ontologyCandidateTrees">Syntax trees containing ontology or workflow-binding syntax.</param>
    /// <param name="hasWorkflowProofObligations">Whether any workflow model declares proof metadata or collisions.</param>
    /// <param name="ct">The cancellation token.</param>
    /// <returns>An active or inactive value-equatable proof input snapshot.</returns>
    public static EquatableOntologyProofInputs Create(
        Compilation compilation,
        ImmutableArray<SyntaxTree> ontologyCandidateTrees,
        bool hasWorkflowProofObligations,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();

        if (WorkflowBindingProofAnalyzer.ProofFaultInjection is not null)
        {
            var empty = GetOrCreateEmptyCatalog(compilation, ct);
            return new EquatableOntologyProofInputs(
                isActive: true,
                assemblyName: compilation.AssemblyName ?? string.Empty,
                hasOntologySyntax: !ontologyCandidateTrees.IsDefaultOrEmpty,
                localCatalog: empty,
                referencedCatalogs: ImmutableArray<ReferencedProofCatalogEntry>.Empty,
                faultInjectionCompilation: compilation,
                hashCode: RuntimeHelpers.GetHashCode(compilation));
        }

        var stamp = CompilationDeclarationFingerprint.GetStamp(compilation);
        var referenced = GetReferencedCatalogsMemoized(compilation, stamp, ct);
        var hasOntologySyntax = !ontologyCandidateTrees.IsDefaultOrEmpty;

        if (!hasOntologySyntax && !hasWorkflowProofObligations && referenced.IsEmpty)
        {
            return Inactive;
        }

        var localCatalog = hasOntologySyntax
            ? GetLocalCatalogMemoized(compilation, ontologyCandidateTrees, stamp, ct)
            : GetOrCreateEmptyCatalog(compilation, ct);

        var assemblyName = compilation.AssemblyName ?? string.Empty;
        var hash = ComputeHash(assemblyName, hasOntologySyntax, localCatalog, referenced);
        return new EquatableOntologyProofInputs(
            isActive: true,
            assemblyName: assemblyName,
            hasOntologySyntax: hasOntologySyntax,
            localCatalog: localCatalog,
            referencedCatalogs: referenced,
            faultInjectionCompilation: null,
            hashCode: hash);
    }

    /// <inheritdoc />
    public bool Equals(EquatableOntologyProofInputs? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (other is null || IsActive != other.IsActive)
        {
            return false;
        }

        if (!IsActive)
        {
            return true;
        }

        if (FaultInjectionCompilation is not null || other.FaultInjectionCompilation is not null)
        {
            return ReferenceEquals(FaultInjectionCompilation, other.FaultInjectionCompilation);
        }

        if (_hashCode != other._hashCode
            || HasOntologySyntax != other.HasOntologySyntax
            || !string.Equals(AssemblyName, other.AssemblyName, StringComparison.Ordinal)
            || ReferencedCatalogs.Length != other.ReferencedCatalogs.Length)
        {
            return false;
        }

        for (var i = 0; i < ReferencedCatalogs.Length; i++)
        {
            if (!ReferencedCatalogs[i].Equals(other.ReferencedCatalogs[i]))
            {
                return false;
            }
        }

        return CatalogsEqual(LocalCatalog, other.LocalCatalog);
    }

    /// <inheritdoc />
    public override bool Equals(object? obj) =>
        obj is EquatableOntologyProofInputs other && Equals(other);

    /// <inheritdoc />
    public override int GetHashCode() => _hashCode;

    private static OntologyActionCatalog GetOrCreateEmptyCatalog(Compilation compilation, CancellationToken ct)
    {
        var existing = Volatile.Read(ref s_emptyCatalog);
        if (existing is not null)
        {
            return existing;
        }

        var created = OntologyActionCatalog.Build(compilation.RemoveAllSyntaxTrees(), ct);
        return Interlocked.CompareExchange(ref s_emptyCatalog, created, null) ?? created;
    }

    private static OntologyActionCatalog GetLocalCatalogMemoized(
        Compilation compilation,
        ImmutableArray<SyntaxTree> ontologyTrees,
        CompilationDeclarationStamp stamp,
        CancellationToken ct)
    {
        var normalizedTrees = NormalizeDistinctTrees(ontologyTrees);
        var cacheKey = (stamp.AssemblyName, stamp.ReferenceHash);

        lock (MemoSync)
        {
            if (s_localCatalogByAssembly.TryGetValue(cacheKey, out var entry)
                && entry.Stamp.Equals(stamp)
                && TreeArraysReferenceEqual(entry.OntologyTrees, normalizedTrees)
                && AllActionSourceTreesLive(compilation, entry.Catalog))
            {
                return entry.Catalog;
            }
        }

        var built = OntologyActionCatalog.Build(compilation, normalizedTrees, ct);

        lock (MemoSync)
        {
            StoreBounded(s_localCatalogByAssembly, s_localCatalogOrder, cacheKey, new LocalCatalogMemoEntry(stamp, normalizedTrees, built));
        }

        return built;
    }

    private static ImmutableArray<SyntaxTree> NormalizeDistinctTrees(ImmutableArray<SyntaxTree> trees)
    {
        if (trees.IsDefaultOrEmpty || trees.Length == 1)
        {
            return trees.IsDefault ? ImmutableArray<SyntaxTree>.Empty : trees;
        }

        var builder = ImmutableArray.CreateBuilder<SyntaxTree>(trees.Length);
        for (var i = 0; i < trees.Length; i++)
        {
            var candidate = trees[i];
            if (!ContainsTree(builder, candidate))
            {
                builder.Add(candidate);
            }
        }

        return builder.ToImmutable();
    }

    private static bool ContainsTree(ImmutableArray<SyntaxTree>.Builder builder, SyntaxTree candidate)
    {
        for (var j = 0; j < builder.Count; j++)
        {
            if (ReferenceEquals(builder[j], candidate))
            {
                return true;
            }
        }

        return false;
    }

    private static bool AllActionSourceTreesLive(Compilation compilation, OntologyActionCatalog catalog)
    {
        var actions = catalog.Actions;
        for (var i = 0; i < actions.Length; i++)
        {
            if (actions[i].Location.SourceTree is { } sourceTree
                && !compilation.ContainsSyntaxTree(sourceTree))
            {
                return false;
            }
        }

        return true;
    }

    private static bool TreeArraysReferenceEqual(ImmutableArray<SyntaxTree> left, ImmutableArray<SyntaxTree> right)
    {
        if (left.Length != right.Length)
        {
            return false;
        }

        for (var i = 0; i < left.Length; i++)
        {
            if (!ReferenceEquals(left[i], right[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static ImmutableArray<ReferencedProofCatalogEntry> GetReferencedCatalogsMemoized(
        Compilation compilation,
        CompilationDeclarationStamp stamp,
        CancellationToken ct)
    {
        var cacheKey = (stamp.AssemblyName, stamp.ReferenceHash);

        lock (MemoSync)
        {
            if (s_referencedCatalogsByAssembly.TryGetValue(cacheKey, out var entry)
                && entry.Stamp.ReferencesEqual(stamp))
            {
                return entry.Catalogs;
            }
        }

        var loaded = ProofCatalogExport.ReadReferencedEntries(compilation, ct);

        lock (MemoSync)
        {
            StoreBounded(s_referencedCatalogsByAssembly, s_referencedCatalogOrder, cacheKey, new ReferencedCatalogMemoEntry(stamp, loaded));
        }

        return loaded;
    }

    private static void StoreBounded<TEntry>(
        Dictionary<(string AssemblyName, ulong ReferenceHash), TEntry> map,
        Queue<(string AssemblyName, ulong ReferenceHash)> order,
        (string AssemblyName, ulong ReferenceHash) key,
        TEntry value)
    {
        if (map.ContainsKey(key))
        {
            map[key] = value;
            return;
        }

        while (map.Count >= MaxAssemblyMemoEntries && order.Count > 0)
        {
            map.Remove(order.Dequeue());
        }

        map[key] = value;
        order.Enqueue(key);
    }

    private static int ComputeHash(
        string assemblyName,
        bool hasOntologySyntax,
        OntologyActionCatalog localCatalog,
        ImmutableArray<ReferencedProofCatalogEntry> referenced)
    {
        unchecked
        {
            var hash = 17;
            hash = (hash * 31) + StringComparer.Ordinal.GetHashCode(assemblyName);
            hash = (hash * 31) + (hasOntologySyntax ? 1 : 0);
            hash = (hash * 31) + localCatalog.Actions.Length;
            for (var i = 0; i < localCatalog.Actions.Length; i++)
            {
                var action = localCatalog.Actions[i];
                hash = (hash * 31) + action.Identity.GetHashCode();
                hash = (hash * 31) + (action.HasWorkflowBinding ? 1 : 0);
                hash = (hash * 31) + StringComparer.Ordinal.GetHashCode(action.BoundWorkflowName ?? string.Empty);
                hash = (hash * 31) + action.Requirement.Formula.GetHashCode();
                hash = (hash * 31) + action.Guarantee.Formula.GetHashCode();
                hash = (hash * 31) + action.Frame.Length;
                hash = (hash * 31) + StringComparer.Ordinal.GetHashCode(action.InvalidReason ?? string.Empty);
                hash = (hash * 31) + LocationHash(action.Location);
            }

            hash = (hash * 31) + localCatalog.AuthorityLattices.Count;
            for (var i = 0; i < referenced.Length; i++)
            {
                hash = (hash * 31) + referenced[i].GetHashCode();
            }

            return hash == 0 ? 1 : hash;
        }
    }

    private static bool CatalogsEqual(OntologyActionCatalog left, OntologyActionCatalog right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left.Actions.Length != right.Actions.Length
            || left.AuthorityLattices.Count != right.AuthorityLattices.Count)
        {
            return false;
        }

        for (var i = 0; i < left.Actions.Length; i++)
        {
            if (!ActionContractsEqual(left.Actions[i], right.Actions[i]))
            {
                return false;
            }
        }

        foreach (var kvp in left.AuthorityLattices)
        {
            if (!right.AuthorityLattices.TryGetValue(kvp.Key, out var rightLattices)
                || kvp.Value.Length != rightLattices.Length)
            {
                return false;
            }

            for (var i = 0; i < kvp.Value.Length; i++)
            {
                if (!string.Equals(kvp.Value[i].StructuralKey(), rightLattices[i].StructuralKey(), StringComparison.Ordinal))
                {
                    return false;
                }
            }
        }

        return true;
    }

    private static bool ActionContractsEqual(OntologyActionContract left, OntologyActionContract right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        return left.Identity.Equals(right.Identity)
            && left.HasWorkflowBinding == right.HasWorkflowBinding
            && string.Equals(left.BoundWorkflowName, right.BoundWorkflowName, StringComparison.Ordinal)
            && string.Equals(left.RequiredAuthority, right.RequiredAuthority, StringComparison.Ordinal)
            && string.Equals(left.CompensatingActionName, right.CompensatingActionName, StringComparison.Ordinal)
            && string.Equals(left.InvalidReason, right.InvalidReason, StringComparison.Ordinal)
            && StringArraysEqual(left.Frame, right.Frame)
            && PredicateContractsEqual(left.Requirement, right.Requirement)
            && PredicateContractsEqual(left.Guarantee, right.Guarantee)
            && LocationsEqual(left.Location, right.Location);
    }

    private static bool PredicateContractsEqual(OntologyPredicateContract left, OntologyPredicateContract right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (!left.Formula.Equals(right.Formula)
            || !string.Equals(left.InvalidReason, right.InvalidReason, StringComparison.Ordinal)
            || !StringArraysEqual(left.OpaqueKeys, right.OpaqueKeys)
            || left.AtomReads.Count != right.AtomReads.Count)
        {
            return false;
        }

        foreach (var kvp in left.AtomReads)
        {
            if (!right.AtomReads.TryGetValue(kvp.Key, out var rightReads)
                || !StringArraysEqual(kvp.Value, rightReads))
            {
                return false;
            }
        }

        return true;
    }

    private static bool StringArraysEqual(ImmutableArray<string> left, ImmutableArray<string> right)
    {
        var lLen = left.IsDefault ? 0 : left.Length;
        var rLen = right.IsDefault ? 0 : right.Length;
        if (lLen != rLen)
        {
            return false;
        }

        for (var i = 0; i < lLen; i++)
        {
            if (!string.Equals(left[i], right[i], StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    private static bool LocationsEqual(Location left, Location right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left.Kind != right.Kind || left.SourceSpan != right.SourceSpan)
        {
            return false;
        }

        if (left.SourceTree is not null || right.SourceTree is not null)
        {
            return ReferenceEquals(left.SourceTree, right.SourceTree);
        }

        return left.Kind == LocationKind.None || left.GetLineSpan().Equals(right.GetLineSpan());
    }

    private static int LocationHash(Location location)
    {
        unchecked
        {
            var hash = (int)location.Kind;
            hash = (hash * 31) + location.SourceSpan.GetHashCode();
            hash = (hash * 31) + (location.SourceTree is null ? 0 : RuntimeHelpers.GetHashCode(location.SourceTree));
            return hash;
        }
    }

    private sealed record LocalCatalogMemoEntry(
        CompilationDeclarationStamp Stamp,
        ImmutableArray<SyntaxTree> OntologyTrees,
        OntologyActionCatalog Catalog);

    private sealed record ReferencedCatalogMemoEntry(
        CompilationDeclarationStamp Stamp,
        ImmutableArray<ReferencedProofCatalogEntry> Catalogs);
}

/// <summary>
/// Value-equatable wrapper for a referenced assembly's <c>[BifrostProofCatalog]</c> attribute payload.
/// </summary>
/// <param name="AssemblyName">The referenced assembly's simple name.</param>
/// <param name="RawJson">The raw <c>ProofCatalogV1</c> JSON string used for fast value equality.</param>
/// <param name="Result">The parsed catalog read result.</param>
internal readonly record struct ReferencedProofCatalogEntry(
    string AssemblyName,
    string RawJson,
    ProofCatalogReadResult Result)
{
    /// <inheritdoc />
    public bool Equals(ReferencedProofCatalogEntry other) =>
        string.Equals(AssemblyName, other.AssemblyName, StringComparison.Ordinal)
        && string.Equals(RawJson, other.RawJson, StringComparison.Ordinal);

    /// <inheritdoc />
    public override int GetHashCode()
    {
        unchecked
        {
            return (StringComparer.Ordinal.GetHashCode(AssemblyName ?? string.Empty) * 31)
                + StringComparer.Ordinal.GetHashCode(RawJson ?? string.Empty);
        }
    }
}
