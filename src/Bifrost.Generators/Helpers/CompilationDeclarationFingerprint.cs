// -----------------------------------------------------------------------
// <copyright file="CompilationDeclarationFingerprint.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Runtime.CompilerServices;

namespace Bifrost.Generators.Helpers;

/// <summary>
/// 128-bit declaration-surface fingerprint for a <see cref="Compilation"/> that remains invariant
/// across ordinary method-body and constructor-body edits while invalidating on any declaration,
/// signature, property/field initializer, attribute, <c>Define</c> override, or ontology binding change.
/// </summary>
internal readonly struct CompilationDeclarationStamp : IEquatable<CompilationDeclarationStamp>
{
    /// <summary>
    /// Initializes a new instance of the <see cref="CompilationDeclarationStamp"/> struct.
    /// </summary>
    /// <param name="hash1">Primary 64-bit declaration skeleton digest.</param>
    /// <param name="hash2">Secondary 64-bit declaration skeleton digest.</param>
    /// <param name="referenceHash">External metadata reference identity digest.</param>
    /// <param name="treeCount">Number of syntax trees in the compilation.</param>
    /// <param name="referenceCount">Number of external references in the compilation.</param>
    /// <param name="assemblyName">Compilation assembly name.</param>
    public CompilationDeclarationStamp(
        ulong hash1,
        ulong hash2,
        ulong referenceHash,
        int treeCount,
        int referenceCount,
        string assemblyName)
    {
        Hash1 = hash1;
        Hash2 = hash2;
        ReferenceHash = referenceHash;
        TreeCount = treeCount;
        ReferenceCount = referenceCount;
        AssemblyName = assemblyName ?? string.Empty;
    }

    /// <summary>Gets the primary 64-bit declaration skeleton digest.</summary>
    public ulong Hash1 { get; }

    /// <summary>Gets the secondary 64-bit declaration skeleton digest.</summary>
    public ulong Hash2 { get; }

    /// <summary>Gets the 64-bit external metadata reference digest.</summary>
    public ulong ReferenceHash { get; }

    /// <summary>Gets the number of syntax trees in the compilation.</summary>
    public int TreeCount { get; }

    /// <summary>Gets the number of external metadata references in the compilation.</summary>
    public int ReferenceCount { get; }

    /// <summary>Gets the compilation assembly name.</summary>
    public string AssemblyName { get; }

    /// <summary>
    /// Determines whether external metadata references and assembly identity match <paramref name="other"/>.
    /// </summary>
    /// <param name="other">The stamp to compare against.</param>
    /// <returns><see langword="true"/> when assembly name and external reference set match.</returns>
    public bool ReferencesEqual(CompilationDeclarationStamp other) =>
        ReferenceHash == other.ReferenceHash
        && ReferenceCount == other.ReferenceCount
        && string.Equals(AssemblyName, other.AssemblyName, StringComparison.Ordinal);

    /// <inheritdoc />
    public bool Equals(CompilationDeclarationStamp other) =>
        Hash1 == other.Hash1
        && Hash2 == other.Hash2
        && ReferenceHash == other.ReferenceHash
        && TreeCount == other.TreeCount
        && ReferenceCount == other.ReferenceCount
        && string.Equals(AssemblyName, other.AssemblyName, StringComparison.Ordinal);

    /// <inheritdoc />
    public override bool Equals(object? obj) =>
        obj is CompilationDeclarationStamp other && Equals(other);

    /// <inheritdoc />
    public override int GetHashCode()
    {
        unchecked
        {
            var hash = (int)Hash1 ^ (int)(Hash1 >> 32);
            hash = (hash * 31) + ((int)Hash2 ^ (int)(Hash2 >> 32));
            hash = (hash * 31) + ((int)ReferenceHash ^ (int)(ReferenceHash >> 32));
            hash = (hash * 31) + TreeCount;
            hash = (hash * 31) + ReferenceCount;
            hash = (hash * 31) + StringComparer.Ordinal.GetHashCode(AssemblyName ?? string.Empty);
            return hash;
        }
    }
}

/// <summary>
/// Computes and caches <see cref="CompilationDeclarationStamp"/> instances per <see cref="SyntaxTree"/>
/// and <see cref="Compilation"/> using weak-keyed tables.
/// </summary>
internal static class CompilationDeclarationFingerprint
{
    private const ulong FnvOffset1 = 14695981039346656037UL;
    private const ulong FnvPrime1 = 1099511628211UL;
    private const ulong Seed2 = 0x9E3779B97F4A7C15UL;
    private const ulong Mul2 = 0xBF58476D1CE4E5B9UL;
    private const ulong ElidedBodySentinel = 0xD6E8FEB86659FD93UL;

    private static readonly ConditionalWeakTable<SyntaxTree, TreeSkeletonBox> TreeCache = new();
    private static readonly ConditionalWeakTable<Compilation, CompilationStampBox> CompilationCache = new();

    /// <summary>
    /// Gets the cached <see cref="CompilationDeclarationStamp"/> for <paramref name="compilation"/>.
    /// </summary>
    /// <param name="compilation">The compilation to fingerprint.</param>
    /// <returns>The computed declaration stamp.</returns>
    public static CompilationDeclarationStamp GetStamp(Compilation compilation) =>
        CompilationCache.GetValue(compilation, static c => new CompilationStampBox(ComputeStamp(c))).Stamp;

    /// <summary>
    /// Verifies that every <see cref="SyntaxTree"/> in <paramref name="trees"/> remains live by
    /// reference identity inside <paramref name="compilation"/>.
    /// </summary>
    /// <param name="compilation">The active compilation.</param>
    /// <param name="trees">The recorded declaring syntax trees.</param>
    /// <returns><see langword="true"/> when all recorded syntax trees are present in <paramref name="compilation"/>.</returns>
    public static bool ContainsAllTrees(Compilation compilation, ImmutableArray<SyntaxTree> trees)
    {
        if (trees.IsDefaultOrEmpty)
        {
            return true;
        }

        for (var i = 0; i < trees.Length; i++)
        {
            if (!compilation.ContainsSyntaxTree(trees[i]))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Collects the deduplicated <see cref="SyntaxTree"/> instances from <paramref name="symbol"/>'s
    /// declaring syntax references, anchored on <paramref name="primaryTree"/>.
    /// </summary>
    /// <param name="symbol">The declared symbol, if resolved.</param>
    /// <param name="primaryTree">The syntax tree hosting the primary node.</param>
    /// <returns>Immutable array of all declaring syntax trees for the symbol.</returns>
    public static ImmutableArray<SyntaxTree> GetDeclaringTrees(ISymbol? symbol, SyntaxTree primaryTree)
    {
        if (symbol is null)
        {
            return ImmutableArray.Create(primaryTree);
        }

        var refs = symbol.DeclaringSyntaxReferences;
        if (refs.Length <= 1)
        {
            return refs.Length == 1 && !ReferenceEquals(refs[0].SyntaxTree, primaryTree)
                ? ImmutableArray.Create(primaryTree, refs[0].SyntaxTree)
                : ImmutableArray.Create(primaryTree);
        }

        var builder = ImmutableArray.CreateBuilder<SyntaxTree>(refs.Length + 1);
        builder.Add(primaryTree);
        for (var i = 0; i < refs.Length; i++)
        {
            var tree = refs[i].SyntaxTree;
            if (!ContainsTree(builder, tree))
            {
                builder.Add(tree);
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

    private static CompilationDeclarationStamp ComputeStamp(Compilation compilation)
    {
        var h1 = FnvOffset1;
        var h2 = Seed2;
        var assemblyName = compilation.AssemblyName ?? string.Empty;
        MixString(assemblyName, ref h1, ref h2);
        MixInt((int)compilation.Options.OutputKind, ref h1, ref h2);
        MixInt((int)compilation.Options.NullableContextOptions, ref h1, ref h2);
        MixInt((int)compilation.Options.GeneralDiagnosticOption, ref h1, ref h2);
        if (compilation.Options.SpecificDiagnosticOptions.Count > 0)
        {
            var diagOpts = compilation.Options.SpecificDiagnosticOptions.OrderBy(static kvp => kvp.Key, StringComparer.Ordinal);
            foreach (var kvp in diagOpts)
            {
                MixString(kvp.Key, ref h1, ref h2);
                MixInt((int)kvp.Value, ref h1, ref h2);
            }
        }

        var refH1 = FnvOffset1;
        var refH2 = Seed2;
        var refCount = 0;
        foreach (var reference in compilation.ExternalReferences)
        {
            MixInt(RuntimeHelpers.GetHashCode(reference), ref refH1, ref refH2);
            MixString(reference.Display ?? string.Empty, ref refH1, ref refH2);
            refCount++;
        }

        MixUInt64(refH1, ref h1, ref h2);
        MixUInt64(refH2, ref h1, ref h2);

        var treeCount = 0;
        foreach (var tree in compilation.SyntaxTrees)
        {
            var treeBox = TreeCache.GetValue(tree, static t => ComputeTreeSkeleton(t));
            MixString(tree.FilePath ?? string.Empty, ref h1, ref h2);
            MixUInt64(treeBox.Hash1, ref h1, ref h2);
            MixUInt64(treeBox.Hash2, ref h1, ref h2);
            treeCount++;
        }

        return new CompilationDeclarationStamp(
            h1,
            h2,
            refH1 ^ ((refH2 << 1) | (refH2 >> 63)),
            treeCount,
            refCount,
            assemblyName);
    }

    private static TreeSkeletonBox ComputeTreeSkeleton(SyntaxTree tree)
    {
        var h1 = FnvOffset1;
        var h2 = Seed2;
        var root = tree.GetRoot();
        AppendNodeSkeleton(root, insideAttributedType: false, ref h1, ref h2);
        return new TreeSkeletonBox(h1, h2);
    }

    private static void AppendNodeSkeleton(
        SyntaxNode node,
        bool insideAttributedType,
        ref ulong h1,
        ref ulong h2)
    {
        var stack = new Stack<(SyntaxNodeOrToken Item, bool InAttributedType, bool IsSentinel)>(64);
        stack.Push((node, insideAttributedType, false));

        while (stack.Count > 0)
        {
            var (item, inAttr, isSentinel) = stack.Pop();
            if (isSentinel)
            {
                MixUInt64(ElidedBodySentinel, ref h1, ref h2);
                continue;
            }

            if (item.IsToken)
            {
                AppendToken(item.AsToken(), ref h1, ref h2);
                continue;
            }

            if (item.AsNode() is not { } current)
            {
                continue;
            }

            MixInt(current.RawKind, ref h1, ref h2);
            PushNodeChildren(stack, current, inAttr);
        }
    }

    private static void PushNodeChildren(
        Stack<(SyntaxNodeOrToken Item, bool InAttributedType, bool IsSentinel)> stack,
        SyntaxNode current,
        bool inAttr)
    {
        if (current is TypeDeclarationSyntax typeDeclaration)
        {
            var preserveBodies = inAttr
                || typeDeclaration.AttributeLists.Count > 0
                || typeDeclaration.Modifiers.Any(SyntaxKind.PartialKeyword)
                || HasWorkflowDeclarationBase(typeDeclaration.BaseList);
            PushAllChildren(stack, typeDeclaration.ChildNodesAndTokens(), preserveBodies);
            return;
        }

        if (!inAttr
            && current is MethodDeclarationSyntax method
            && CanElideMethodBody(method))
        {
            stack.Push((default, false, true));
            PushElidedCallableChildren(stack, method.ChildNodesAndTokens(), excludeInitializer: false);
            return;
        }

        if (!inAttr
            && current is ConstructorDeclarationSyntax constructor
            && CanElideConstructorBody(constructor))
        {
            stack.Push((default, false, true));
            PushElidedCallableChildren(stack, constructor.ChildNodesAndTokens(), excludeInitializer: true);
            return;
        }

        PushAllChildren(stack, current.ChildNodesAndTokens(), inAttr);
    }

    private static void PushAllChildren(
        Stack<(SyntaxNodeOrToken Item, bool InAttributedType, bool IsSentinel)> stack,
        ChildSyntaxList children,
        bool inAttr)
    {
        for (int i = children.Count - 1; i >= 0; i--)
        {
            stack.Push((children[i], inAttr, false));
        }
    }

    private static void PushElidedCallableChildren(
        Stack<(SyntaxNodeOrToken Item, bool InAttributedType, bool IsSentinel)> stack,
        ChildSyntaxList children,
        bool excludeInitializer)
    {
        for (int i = children.Count - 1; i >= 0; i--)
        {
            var child = children[i];
            if (ShouldIncludeElidedChild(child, excludeInitializer))
            {
                stack.Push((child, false, false));
            }
        }
    }

    private static bool ShouldIncludeElidedChild(SyntaxNodeOrToken child, bool excludeInitializer)
    {
        if (child.IsToken)
        {
            return true;
        }

        if (child.AsNode() is not { } node)
        {
            return false;
        }

        if (node is BlockSyntax or ArrowExpressionClauseSyntax)
        {
            return false;
        }

        return !excludeInitializer || node is not ConstructorInitializerSyntax;
    }

    private static bool CanElideMethodBody(MethodDeclarationSyntax method)
    {
        if (string.Equals(method.Identifier.ValueText, "Define", StringComparison.Ordinal))
        {
            return false;
        }

        if (method.Body is null && method.ExpressionBody is null)
        {
            return false;
        }

        if (method.Body is not null && ContainsOntologyBindingSyntax(method.Body))
        {
            return false;
        }

        if (method.ExpressionBody is not null && ContainsOntologyBindingSyntax(method.ExpressionBody))
        {
            return false;
        }

        return true;
    }

    private static bool HasWorkflowDeclarationBase(BaseListSyntax? baseList)
    {
        if (baseList is null)
        {
            return false;
        }

        foreach (var token in baseList.DescendantTokens())
        {
            if (token.RawKind == (int)SyntaxKind.IdentifierToken
                && token.ValueText is "Workflow" or "WorkflowDefinition")
            {
                return true;
            }
        }

        return false;
    }

    private static bool CanElideConstructorBody(ConstructorDeclarationSyntax constructor)
    {
        if (constructor.Modifiers.Any(SyntaxKind.StaticKeyword))
        {
            return false;
        }

        if (constructor.Body is null && constructor.ExpressionBody is null)
        {
            return false;
        }

        if (constructor.Body is not null && ContainsOntologyBindingSyntax(constructor.Body))
        {
            return false;
        }

        if (constructor.ExpressionBody is not null && ContainsOntologyBindingSyntax(constructor.ExpressionBody))
        {
            return false;
        }

        if (constructor.Initializer is not null && ContainsOntologyBindingSyntax(constructor.Initializer))
        {
            return false;
        }

        return true;
    }

    private static bool ContainsOntologyBindingSyntax(SyntaxNode bodyNode)
    {
        foreach (var token in bodyNode.DescendantTokens())
        {
            if (token.RawKind == (int)SyntaxKind.IdentifierToken
                && token.ValueText is "BoundToWorkflow" or "BindingType" or "BoundWorkflow")
            {
                return true;
            }
        }

        return false;
    }

    private static void AppendToken(SyntaxToken token, ref ulong h1, ref ulong h2)
    {
        var rawKind = token.RawKind;
        MixInt(rawKind, ref h1, ref h2);
        if (rawKind == (int)SyntaxKind.IdentifierToken)
        {
            MixString(token.ValueText, ref h1, ref h2);
            return;
        }

        var fixedText = SyntaxFacts.GetText((SyntaxKind)rawKind);
        MixString(fixedText.Length > 0 ? fixedText : token.Text, ref h1, ref h2);
    }

    private static void MixInt(int value, ref ulong h1, ref ulong h2) =>
        MixUInt64(unchecked((ulong)value), ref h1, ref h2);

    private static void MixUInt64(ulong value, ref ulong h1, ref ulong h2)
    {
        unchecked
        {
            h1 = (h1 ^ value) * FnvPrime1;
            var mixed = (value ^ (value >> 30)) * Mul2;
            h2 = ((h2 ^ mixed) * Mul2) + 0x94D049BB133111EBUL;
        }
    }

    private static void MixString(string value, ref ulong h1, ref ulong h2)
    {
        unchecked
        {
            MixInt(value.Length, ref h1, ref h2);
            for (var i = 0; i < value.Length; i++)
            {
                var ch = (ulong)value[i];
                h1 = (h1 ^ ch) * FnvPrime1;
                h2 = ((h2 << 7) | (h2 >> 57)) ^ (ch * Mul2);
            }
        }
    }

    private sealed class TreeSkeletonBox(ulong hash1, ulong hash2)
    {
        public ulong Hash1 { get; } = hash1;

        public ulong Hash2 { get; } = hash2;
    }

    private sealed class CompilationStampBox(CompilationDeclarationStamp stamp)
    {
        public CompilationDeclarationStamp Stamp { get; } = stamp;
    }
}
