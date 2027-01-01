// =============================================================================
// <copyright file="ServiceCompiler.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text;
using System.Text.Json;
#if BIFROST_ANALYZER
using Bifrost.Generators.ServiceModel;
#else
using Bifrost.Services;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel.Compilation;
#else
namespace Bifrost.Services.Compilation;
#endif

/// <summary>Validates both declaration formats and emits a deterministic service and role contracts.</summary>
public static class ServiceCompiler
{
    /// <summary>The original graph format and the dispatcher and worker role schema.</summary>
    public const int FormatVersion = 1;

    /// <summary>The latest canonical normalization contract for a service graph.</summary>
    /// <remarks>
    /// Version 2 fills the five dispatch outcome edges and keeps join sources in declared order.
    /// Version 3 also normalizes the line endings of each custom cadence payload, so a CRLF checkout compiles to the same digest.
    /// A graph keeps the version it declares, so selecting a newer version is a deliberate change of graph identity.
    /// </remarks>
    public const int CurrentNormalizationVersion = 3;

    internal const int OrderedJoinNormalizationVersion = 2;

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>Compiles a portable JSON declaration with the same graph validation as C# authoring.</summary>
    /// <remarks>
    /// A format 4 declaration is identified by its RFC 8785 canonical bytes: its digest is their SHA-256, and the
    /// compiled service keeps their text as <see cref="CompiledService.PortableJson"/>.
    /// </remarks>
    public static ServiceCompilation CompileJson(string json, IReadOnlyDictionary<VersionedKey, ServiceDefinition>? modules = null) =>
        CompileJson(json, modules, null);

    /// <summary>Compiles a portable JSON declaration, and checks each run migration of a format 4 declaration against its source.</summary>
    /// <param name="json">The declaration.</param>
    /// <param name="modules">The modules that the declaration imports.</param>
    /// <param name="programs">Gives the canonical text of a program by its digest, or null when the caller has no store of programs.</param>
    /// <returns>The compilation.</returns>
    internal static ServiceCompilation CompileJson(
        string json, IReadOnlyDictionary<VersionedKey, ServiceDefinition>? modules, Func<string, string?>? programs)
    {
        var graph = ReadPortableJsonCore(json, programs, out var portableDigest, out var error);
        if (graph is null)
        {
            return new(null, [error!]);
        }

        var result = graph.FormatVersion == CanonicalGraphJson.PortableFormatVersion
            ? CompilePortable(graph, modules, portableDigest)
            : Compile(graph, modules);
        return result.IsSuccess ? result : result with
        {
            Diagnostics = JsonDeclarationLocations.Attach(graph, result.Diagnostics),
        };
    }

    /// <summary>Parses a portable definition for use as a pinned module in the common validation pipeline.</summary>
    /// <remarks>
    /// The header is read first. A format version or a feature that this host does not support gives <c>BF102</c>
    /// with the value that was found. A document that is not readable still gives <c>BF001</c>. A format 4 document
    /// is read from its canonical bytes and checked against the closed contract, which reports the first fault with
    /// its stable id and JSON pointer.
    /// </remarks>
    public static ServiceDefinition? ReadPortableJson(string json, out CompilerDiagnostic? diagnostic) => ReadPortableJson(json, null, out diagnostic);

    /// <summary>Parses a portable definition, and checks each run migration of a format 4 definition against its source.</summary>
    /// <param name="json">The declaration.</param>
    /// <param name="programs">Gives the canonical text of a program by its digest, or null when the caller has no store of programs.</param>
    /// <param name="diagnostic">The first fault, when the result is null.</param>
    /// <returns>The definition, or null.</returns>
    internal static ServiceDefinition? ReadPortableJson(string json, Func<string, string?>? programs, out CompilerDiagnostic? diagnostic) =>
        ReadPortableJsonCore(json, programs, out _, out diagnostic);

    private static ServiceDefinition? ReadPortableJsonCore(
        string json, Func<string, string?>? programs, out string? portableDigest, out CompilerDiagnostic? diagnostic)
    {
        PortablePlatform.ThrowIfNull(json, nameof(json));
        portableDigest = null;
        var portable = ProbeHeader(json, programs, out portableDigest, out diagnostic);
        if (diagnostic is not null || portable is not null)
        {
            return portable;
        }

        try
        {
            var graph = JsonSerializer.Deserialize(json, CompilerJsonContext.Default.ServiceDefinition);
            diagnostic = graph is null ? new("BF001", "$", "A service declaration JSON object is required.") : null;
            return graph;
        }
        catch (Exception error) when (error is JsonException or ArgumentException)
        {
            var parse = error as JsonException;
            diagnostic = new("BF001", "$", "The service declaration contains invalid JSON or values.")
            {
                Source = new(null, OneBased(parse?.LineNumber), OneBased(parse?.BytePositionInLine), string.Empty),
            };
            return null;
        }
    }

    private static int? OneBased(long? value) => value is >= 0 and < int.MaxValue ? (int)value + 1 : null;

    /// <summary>Reads the header of a declaration, and reads the whole declaration when it is format 4.</summary>
    /// <param name="json">The declaration text.</param>
    /// <param name="programs">Gives the canonical text of a program by its digest, or null when the caller has no store of programs.</param>
    /// <param name="portableDigest">Receives the SHA-256 digest of the canonical UTF-8 bytes when the declaration is format 4.</param>
    /// <param name="diagnostic">
    /// The <c>BF102</c> of a format version or a feature that this host does not support, or the first fault of a
    /// format 4 declaration. Null when the declaration reader of format 1 and 2 must read the document.
    /// </param>
    /// <returns>The model of a valid format 4 declaration, or null.</returns>
    /// <remarks>
    /// A legacy declaration goes on to the declaration reader. So does a document with no readable header, and that
    /// reader reports it as <c>BF001</c>, as before. The probe stops at the format version of a legacy declaration,
    /// so it adds one copy of the text and no second parse.
    /// </remarks>
    private static ServiceDefinition? ProbeHeader(
        string json, Func<string, string?>? programs, out string? portableDigest, out CompilerDiagnostic? diagnostic)
    {
        diagnostic = null;
        portableDigest = null;
        int length;
        try
        {
            length = StrictUtf8.GetByteCount(json);
        }
        catch (EncoderFallbackException)
        {
            return null;
        }

        using var lease = Bifrost.Buffers.PooledArrayLease<byte>.Rent(length);
        StrictUtf8.GetBytes(json, 0, json.Length, lease.RawArray, 0);
        return ProbeHeaderBytes(lease.Span, programs, out portableDigest, out diagnostic);
    }

    private static ServiceDefinition? ProbeHeaderBytes(
        ReadOnlySpan<byte> bytes, Func<string, string?>? programs, out string? portableDigest, out CompilerDiagnostic? diagnostic)
    {
        var (fault, portable) = CanonicalGraphJson.Header.Probe(bytes).Match(
            legacy: static _ => ((CompilerDiagnostic?)null, false),
            portable: static _ => ((CompilerDiagnostic?)null, true),
            unsupportedFormat: static (version, at) => ((CompilerDiagnostic?)new("BF102", "formatVersion", $"Unsupported service graph format version {version.ToString(CultureInfo.InvariantCulture)}.")
            {
                Source = new(null, at.Line, at.Column, "/formatVersion"),
            }, false),
            unsupportedFeature: static (feature, index, at) => ((CompilerDiagnostic?)new("BF102", "features", $"Unsupported service graph feature '{GraphValidator.DisplayId(feature)}'.")
            {
                Source = new(null, at.Line, at.Column, $"/features/{index.ToString(CultureInfo.InvariantCulture)}"),
            }, false),
            undetermined: static () => ((CompilerDiagnostic?)null, false));
        diagnostic = fault;
        if (!portable)
        {
            portableDigest = null;
            return null;
        }

        return ReadPortableDocument(bytes, programs, out portableDigest, out diagnostic);
    }

    /// <summary>Canonicalizes a format 4 declaration and reads its canonical text.</summary>
    /// <remarks>A document with no canonical form, for example one with a repeated member name, gives <c>BF001</c> at its place.</remarks>
    private static ServiceDefinition? ReadPortableDocument(
        ReadOnlySpan<byte> utf8Json, Func<string, string?>? programs, out string? portableDigest, out CompilerDiagnostic? diagnostic)
    {
        portableDigest = null;
        if (!CanonicalGraphJson.TryCanonicalize(utf8Json, out var canonical, out var fault))
        {
            var reason = fault.Kind switch
            {
                CanonicalGraphJson.FaultKind.DuplicateName => "An object of the service declaration repeats a member name.",
                CanonicalGraphJson.FaultKind.InvalidText => "The service declaration contains text that is not valid Unicode.",
                CanonicalGraphJson.FaultKind.NumberOutOfRange => "The service declaration contains a number outside the range of the contract.",
                _ => "The service declaration contains invalid JSON or values.",
            };
            diagnostic = new("BF001", "$", reason) { Source = new(null, fault.Line, fault.Column, string.Empty) };
            return null;
        }

        var canonicalText = StrictUtf8.GetString(canonical);
        var definition = PortableServiceReader.Read(canonical, canonicalText, programs, out diagnostic);
        if (definition is not null)
        {
            portableDigest = CanonicalGraphJson.ComputeDigest(canonical);
        }

        return definition;
    }

    /// <summary>Compiles a declaration without evaluating or invoking any application bindings.</summary>
    /// <remarks>
    /// A format 4 declaration compiles only as <see cref="ReadPortableJson(string, out CompilerDiagnostic?)"/> read it, because its identity is the
    /// canonical text of its document. A changed copy gives <c>BF102</c>.
    /// </remarks>
    public static ServiceCompilation Compile(
        ServiceDefinition definition,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition>? modules = null)
    {
        PortablePlatform.ThrowIfNull(definition, nameof(definition));
        if (definition.FormatVersion == CanonicalGraphJson.PortableFormatVersion)
        {
            return IsReadFromItsSource(definition)
                ? CompilePortable(definition, modules)
                : Failed([new("BF102", "formatVersion", "A format 4 declaration compiles only as read from its canonical JSON document.")]);
        }

        var diagnostics = new List<CompilerDiagnostic>();
        var graph = GraphValidator.Normalize(definition);
        GraphValidator.Validate(graph, diagnostics);
        if (diagnostics.Count != 0)
        {
            return Failed(diagnostics);
        }

        var resolved = new Dictionary<VersionedKey, ResolvedModule>();
        ResolveImports(graph, modules, resolved, [], diagnostics);
        if (diagnostics.Count != 0)
        {
            return Failed(diagnostics);
        }

        var (json, digest) = Serialize(graph);
        return new(Emit(graph, digest, json, resolved), []);
    }

    /// <summary>Compiles a format 4 declaration that the reader built from canonical text.</summary>
    /// <remarks>
    /// The graph is not normalized: the host does not sort, fill in or strip anything. The digest is the SHA-256 of
    /// the canonical text, so it is the hash of the input bytes when the input is canonical.
    /// </remarks>
    private static ServiceCompilation CompilePortable(
        ServiceDefinition graph,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition>? modules,
        string? precomputedDigest = null)
    {
        var diagnostics = new List<CompilerDiagnostic>();
        GraphValidator.Validate(graph, diagnostics);
        if (diagnostics.Count != 0)
        {
            return Failed(diagnostics);
        }

        if (PortableCostModel.Check(graph) is { } limit)
        {
            return Failed([limit]);
        }

        var resolved = new Dictionary<VersionedKey, ResolvedModule>();
        ResolveImports(graph, modules, resolved, [], diagnostics);
        if (diagnostics.Count != 0)
        {
            return Failed(diagnostics);
        }

        var json = graph.PortableSource!;
        return new(Emit(graph, precomputedDigest ?? PortableDigest(json), json, resolved), []);
    }

    /// <summary>Computes the digest of a format 4 declaration: the SHA-256 of its canonical text.</summary>
    private static string PortableDigest(string canonical)
    {
#if BIFROST_ANALYZER
        return CanonicalGraphJson.ComputeDigest(StrictUtf8.GetBytes(canonical));
#else
        return Bifrost.Buffers.Utf8Sha256.HexLower(canonical);
#endif
    }

    /// <summary>
    /// Tells whether a format 4 model is the model that its canonical text gives. A copy that was changed after it was
    /// read is not, and it cannot use the identity of the text.
    /// </summary>
    private static bool IsReadFromItsSource(ServiceDefinition graph) =>
        graph.PortableSource is { } source
        && PortableServiceReader.Read(source, out _) is { } read
        && JsonSerializer.Serialize(read, CompilerJsonContext.Default.ServiceDefinition) ==
            JsonSerializer.Serialize(graph, CompilerJsonContext.Default.ServiceDefinition);

    private static CompiledService Emit(ServiceDefinition graph, string digest, string json, Dictionary<VersionedKey, ResolvedModule> resolved)
    {
        var transitions = ImmutableArray.CreateBuilder<WorkflowTransitionTable>(graph.Workflows.Length);
        foreach (var workflow in graph.Workflows)
        {
            transitions.Add(new WorkflowTransitionTable(workflow));
        }

        ImmutableArray<ResolvedModule> orderedModules;
        if (resolved.Count == 0)
        {
            orderedModules = [];
        }
        else
        {
            var moduleArray = new ResolvedModule[resolved.Count];
            resolved.Values.CopyTo(moduleArray, 0);
            Array.Sort(moduleArray, static (left, right) =>
            {
                var cmp = StringComparer.Ordinal.Compare(left.Key.Name, right.Key.Name);
                return cmp != 0 ? cmp : left.Key.Version.CompareTo(right.Key.Version);
            });
            orderedModules = ImmutableArray.Create(moduleArray);
        }

        return new CompiledService(
            graph, digest, json,
            RoleArtifacts.Coordinator(graph, digest),
            RoleArtifacts.Dispatcher(graph, digest),
            RoleArtifacts.Worker(graph, digest),
            transitions.MoveToImmutable(),
            orderedModules);
    }

    private static ServiceCompilation Failed(List<CompilerDiagnostic> errors) => new(null,
        [.. errors.OrderBy(error => error.Path, StringComparer.Ordinal).ThenBy(error => error.Code, StringComparer.Ordinal)
            .ThenBy(error => error.Message, StringComparer.Ordinal)]);

    private static (string Json, string Digest) Serialize(ServiceDefinition graph)
    {
#if BIFROST_ANALYZER
        var utf8 = JsonSerializer.SerializeToUtf8Bytes(graph, CompilerJsonContext.Default.ServiceDefinition);
        return (Encoding.UTF8.GetString(utf8), PortablePlatform.Sha256Hex(utf8));
#else
        using var scope = Bifrost.Buffers.PooledJsonWriterScope.RentDefaultEscaping();
        JsonSerializer.Serialize(scope.Writer, graph, CompilerJsonContext.Default.ServiceDefinition);
        scope.Writer.Flush();
        var span = scope.WrittenSpan;
        return (Encoding.UTF8.GetString(span), Bifrost.Buffers.Utf8Sha256.HexLower(span));
#endif
    }

    private static string ComputeDigest(ServiceDefinition graph)
    {
#if BIFROST_ANALYZER
        return PortablePlatform.Sha256Hex(JsonSerializer.SerializeToUtf8Bytes(graph, CompilerJsonContext.Default.ServiceDefinition));
#else
        using var scope = Bifrost.Buffers.PooledJsonWriterScope.RentDefaultEscaping();
        JsonSerializer.Serialize(scope.Writer, graph, CompilerJsonContext.Default.ServiceDefinition);
        scope.Writer.Flush();
        return Bifrost.Buffers.Utf8Sha256.HexLower(scope.WrittenSpan);
#endif
    }

    private static void ResolveImports(
        ServiceDefinition graph,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition>? modules,
        Dictionary<VersionedKey, ResolvedModule> resolved,
        HashSet<VersionedKey> visiting,
        List<CompilerDiagnostic> diagnostics)
    {
        foreach (var reference in graph.Imports)
        {
            ResolveImportReference(reference, modules, resolved, visiting, diagnostics);
        }
    }

    private static void ResolveImportReference(
        ModuleReference reference,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition>? modules,
        Dictionary<VersionedKey, ResolvedModule> resolved,
        HashSet<VersionedKey> visiting,
        List<CompilerDiagnostic> diagnostics)
    {
        var path = $"imports/{reference.Key.Name}:{reference.Key.Version}";
        if (resolved.TryGetValue(reference.Key, out var known))
        {
            if (!StringComparer.Ordinal.Equals(reference.Digest, known.Digest))
            {
                diagnostics.Add(new("BF110", path, "The module was already resolved with a different digest."));
            }

            return;
        }

        if (!visiting.Add(reference.Key))
        {
            diagnostics.Add(new("BF110", path, "The module import graph contains a cycle."));
            return;
        }

        ResolveUnvisitedImport(reference, path, modules, resolved, visiting, diagnostics);
        visiting.Remove(reference.Key);
    }

    private static void ResolveUnvisitedImport(
        ModuleReference reference,
        string path,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition>? modules,
        Dictionary<VersionedKey, ResolvedModule> resolved,
        HashSet<VersionedKey> visiting,
        List<CompilerDiagnostic> diagnostics)
    {
        if (modules is null || !modules.TryGetValue(reference.Key, out var module))
        {
            diagnostics.Add(new("BF110", path, "The versioned module is unavailable."));
            return;
        }

        if (module.FormatVersion == CanonicalGraphJson.PortableFormatVersion && !IsReadFromItsSource(module))
        {
            diagnostics.Add(new("BF110", path, "A format 4 module must be supplied as read from its canonical JSON document."));
            return;
        }

        var portable = module.FormatVersion == CanonicalGraphJson.PortableFormatVersion;
        var normalized = portable ? module : GraphValidator.Normalize(module);
        var moduleErrors = new List<CompilerDiagnostic>();
        GraphValidator.Validate(normalized, moduleErrors);
        if (portable && PortableCostModel.Check(normalized) is { } limit)
        {
            moduleErrors.Add(limit);
        }

        if (moduleErrors.Count > 0)
        {
            AppendPrefixedErrors(diagnostics, moduleErrors, path);
            return;
        }

        var source = normalized.PortableSource;
        var digest = portable && source is not null ? PortableDigest(source) : ComputeDigest(normalized);
        if (!StringComparer.Ordinal.Equals(reference.Key.Name, normalized.ServiceKey) ||
            !StringComparer.Ordinal.Equals(reference.Digest, digest))
        {
            diagnostics.Add(new("BF110", path, "The imported module key and digest must match the supplied graph."));
            return;
        }

        ResolveImports(normalized, modules, resolved, visiting, diagnostics);
        resolved.Add(reference.Key, new(reference.Key, digest, normalized));
    }

    private static void AppendPrefixedErrors(List<CompilerDiagnostic> diagnostics, List<CompilerDiagnostic> moduleErrors, string path)
    {
        for (var i = 0; i < moduleErrors.Count; i++)
        {
            var error = moduleErrors[i];
            diagnostics.Add(error with { Path = $"{path}/{error.Path}" });
        }
    }
}
