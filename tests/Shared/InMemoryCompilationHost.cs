// =============================================================================
// <copyright file="InMemoryCompilationHost.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Linq;
using System.Reflection.PortableExecutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Bifrost.Tests.Shared;

/// <summary>
/// Canonical Ring 2 Roslyn compilation host (U-24, BFI035). Loads core and host
/// <see cref="MetadataReference"/> sets once per process and exposes static seed
/// <see cref="CSharpCompilation"/> instances so test compilations share Roslyn's
/// <c>ReferenceManager</c> in O(1) without repeated filesystem scans or metadata binding.
/// </summary>
internal static class InMemoryCompilationHost
{
    private static readonly ConcurrentDictionary<string, PortableExecutableReference> FileReferences =
        new(StringComparer.Ordinal);

    private static readonly Lazy<ImmutableArray<MetadataReference>> CoreReferencesLazy =
        new(LoadCoreReferences);

    private static readonly Lazy<ImmutableArray<MetadataReference>> HostReferencesLazy =
        new(LoadHostReferences);

    private static readonly Lazy<CSharpCompilation> SeedCoreCompilationLazy =
        new(() => CSharpCompilation.Create(
            "Bifrost.Tests.CoreSeed",
            references: CoreReferencesLazy.Value,
            options: DefaultOptions));

    private static readonly Lazy<CSharpCompilation> SeedHostCompilationLazy =
        new(() => CSharpCompilation.Create(
            "Bifrost.Tests.HostSeed",
            references: HostReferencesLazy.Value,
            options: DefaultOptions));

    /// <summary>Gets the default library compilation options with nullable reference types enabled.</summary>
    public static CSharpCompilationOptions DefaultOptions { get; } =
        new(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable);

    /// <summary>Gets the deterministic, sorted core BCL metadata references loaded once per process.</summary>
    public static ImmutableArray<MetadataReference> CoreReferences => CoreReferencesLazy.Value;

    /// <summary>Gets the deterministic, sorted host + TPA metadata references loaded once per process.</summary>
    public static ImmutableArray<MetadataReference> HostReferences => HostReferencesLazy.Value;

    /// <summary>Gets the static seed compilation backed by <see cref="CoreReferences"/>.</summary>
    public static CSharpCompilation SeedCoreCompilation => SeedCoreCompilationLazy.Value;

    /// <summary>Gets the static seed compilation backed by <see cref="HostReferences"/>.</summary>
    public static CSharpCompilation SeedHostCompilation => SeedHostCompilationLazy.Value;

    /// <summary>Returns a process-cached <see cref="PortableExecutableReference"/> for <paramref name="path"/>.</summary>
    /// <param name="path">The assembly file path.</param>
    /// <returns>The cached metadata reference.</returns>
    public static PortableExecutableReference GetFileReference(string path)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        return FileReferences.GetOrAdd(path, static file => MetadataReference.CreateFromFile(file));
    }

    /// <summary>
    /// Clones <see cref="SeedCoreCompilation"/> with the requested assembly name, syntax trees,
    /// optional additional references, and options, sharing Roslyn's reference manager when
    /// <paramref name="extraReferences"/> is empty.
    /// </summary>
    /// <param name="assemblyName">The target compilation assembly name.</param>
    /// <param name="syntaxTrees">Optional syntax trees to add.</param>
    /// <param name="extraReferences">Optional additional metadata references.</param>
    /// <param name="options">Optional compilation options overriding <see cref="DefaultOptions"/>.</param>
    /// <returns>The configured compilation.</returns>
    public static CSharpCompilation CreateFromCore(
        string assemblyName,
        IEnumerable<SyntaxTree>? syntaxTrees = null,
        IEnumerable<MetadataReference>? extraReferences = null,
        CSharpCompilationOptions? options = null) =>
        CloneSeed(SeedCoreCompilation, assemblyName, syntaxTrees, extraReferences, options);

    /// <summary>
    /// Clones <see cref="SeedHostCompilation"/> with the requested assembly name, syntax trees,
    /// optional additional references, and options, sharing Roslyn's reference manager when
    /// <paramref name="extraReferences"/> is empty.
    /// </summary>
    /// <param name="assemblyName">The target compilation assembly name.</param>
    /// <param name="syntaxTrees">Optional syntax trees to add.</param>
    /// <param name="extraReferences">Optional additional metadata references.</param>
    /// <param name="options">Optional compilation options overriding <see cref="DefaultOptions"/>.</param>
    /// <returns>The configured compilation.</returns>
    public static CSharpCompilation CreateFromHost(
        string assemblyName,
        IEnumerable<SyntaxTree>? syntaxTrees = null,
        IEnumerable<MetadataReference>? extraReferences = null,
        CSharpCompilationOptions? options = null) =>
        CloneSeed(SeedHostCompilation, assemblyName, syntaxTrees, extraReferences, options);

    /// <summary>
    /// Creates a compilation with an explicit reference list (used by multi-assembly fixtures that
    /// reference an in-memory <see cref="CompilationReference"/> or minimal reference subset).
    /// </summary>
    /// <param name="assemblyName">The target compilation assembly name.</param>
    /// <param name="syntaxTrees">Optional syntax trees.</param>
    /// <param name="references">The explicit reference set.</param>
    /// <param name="options">Optional compilation options overriding <see cref="DefaultOptions"/>.</param>
    /// <returns>The configured compilation.</returns>
    public static CSharpCompilation CreateWithReferences(
        string assemblyName,
        IEnumerable<SyntaxTree>? syntaxTrees,
        IEnumerable<MetadataReference> references,
        CSharpCompilationOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(assemblyName);
        ArgumentNullException.ThrowIfNull(references);
        var materializedTrees = syntaxTrees is null
            ? []
            : syntaxTrees as SyntaxTree[] ?? syntaxTrees.ToArray();
        return CSharpCompilation.Create(
            assemblyName,
            materializedTrees,
            references,
            options ?? DefaultOptions);
    }

    private static CSharpCompilation CloneSeed(
        CSharpCompilation seed,
        string assemblyName,
        IEnumerable<SyntaxTree>? syntaxTrees,
        IEnumerable<MetadataReference>? extraReferences,
        CSharpCompilationOptions? options)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(assemblyName);
        var compilation = seed.WithAssemblyName(assemblyName);
        if (options is not null)
        {
            compilation = compilation.WithOptions(options);
        }

        if (extraReferences is not null)
        {
            compilation = compilation.AddReferences(extraReferences);
        }

        if (syntaxTrees is not null)
        {
            var materializedTrees = syntaxTrees as SyntaxTree[] ?? syntaxTrees.ToArray();
            compilation = compilation.AddSyntaxTrees(materializedTrees);
        }

        return compilation;
    }

    private static ImmutableArray<MetadataReference> LoadCoreReferences()
    {
        var tpa = AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") as string ?? string.Empty;
        var builder = ImmutableArray.CreateBuilder<MetadataReference>();
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var path in tpa.Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries)
            .OrderBy(static item => item, StringComparer.Ordinal))
        {
            if (!IsCoreAssembly(path) || !seen.Add(Path.GetFileName(path)))
            {
                continue;
            }

            builder.Add(GetFileReference(path));
        }

        return builder.ToImmutable();
    }

    private static ImmutableArray<MetadataReference> LoadHostReferences()
    {
        var paths = new SortedDictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        CollectTrustedPlatformAssemblies(paths);
        CollectBaseDirectoryAssemblies(paths);
        CollectLoadedDomainAssemblies(paths);

        var builder = ImmutableArray.CreateBuilder<MetadataReference>(paths.Count);
        foreach (var path in paths.Values)
        {
            builder.Add(GetFileReference(path));
        }

        return builder.ToImmutable();
    }

    private static void CollectTrustedPlatformAssemblies(SortedDictionary<string, string> paths)
    {
        var tpa = AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") as string ?? string.Empty;
        foreach (var path in tpa.Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries))
        {
            TryAddManagedAssembly(paths, path);
        }
    }

    private static void CollectBaseDirectoryAssemblies(SortedDictionary<string, string> paths)
    {
        if (!Directory.Exists(AppContext.BaseDirectory))
        {
            return;
        }

        foreach (var path in Directory.EnumerateFiles(AppContext.BaseDirectory, "*.dll"))
        {
            TryAddManagedAssembly(paths, path);
        }
    }

    private static void CollectLoadedDomainAssemblies(SortedDictionary<string, string> paths)
    {
        foreach (var assembly in AppDomain.CurrentDomain.GetAssemblies())
        {
            if (assembly.IsDynamic || string.IsNullOrEmpty(assembly.Location))
            {
                continue;
            }

            TryAddManagedAssembly(paths, assembly.Location);
        }
    }

    private static void TryAddManagedAssembly(SortedDictionary<string, string> paths, string path)
    {
        if (string.IsNullOrWhiteSpace(path) || !File.Exists(path))
        {
            return;
        }

        var fileName = Path.GetFileName(path);
        if (paths.ContainsKey(fileName) || !IsManagedAssembly(path))
        {
            return;
        }

        paths[fileName] = path;
    }

    private static bool IsManagedAssembly(string path)
    {
        try
        {
            using var stream = File.OpenRead(path);
            using var reader = new PEReader(stream);
            return reader.HasMetadata;
        }
        catch (BadImageFormatException)
        {
            return false;
        }
        catch (IOException)
        {
            return false;
        }
    }

    private static bool IsCoreAssembly(string path)
    {
        var name = Path.GetFileName(path);
        return name.StartsWith("System", StringComparison.OrdinalIgnoreCase)
            || string.Equals(name, "mscorlib.dll", StringComparison.OrdinalIgnoreCase)
            || string.Equals(name, "netstandard.dll", StringComparison.OrdinalIgnoreCase);
    }
}
