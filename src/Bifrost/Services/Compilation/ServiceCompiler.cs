// =============================================================================
// <copyright file="ServiceCompiler.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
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

    /// <summary>Compiles a portable JSON declaration with the same graph validation as C# authoring.</summary>
    public static ServiceCompilation CompileJson(string json, IReadOnlyDictionary<VersionedKey, ServiceDefinition>? modules = null)
    {
        var graph = ReadPortableJson(json, out var error);
        if (graph is null)
        {
            return new(null, [error!]);
        }

        var result = Compile(graph, modules);
        return result.IsSuccess ? result : result with
        {
            Diagnostics = JsonDeclarationLocations.Attach(graph, result.Diagnostics),
        };
    }

    /// <summary>Parses a portable definition for use as a pinned module in the common validation pipeline.</summary>
    public static ServiceDefinition? ReadPortableJson(string json, out CompilerDiagnostic? diagnostic)
    {
        PortablePlatform.ThrowIfNull(json, nameof(json));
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

    /// <summary>Compiles a declaration without evaluating or invoking any application bindings.</summary>
    public static ServiceCompilation Compile(
        ServiceDefinition definition,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition>? modules = null)
    {
        PortablePlatform.ThrowIfNull(definition, nameof(definition));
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

        var service = new CompiledService(
            graph, digest, json,
            RoleArtifacts.Coordinator(graph, digest),
            RoleArtifacts.Dispatcher(graph, digest),
            RoleArtifacts.Worker(graph, digest),
            transitions.MoveToImmutable(),
            orderedModules);
        return new(service, []);
    }

    private static ServiceCompilation Failed(List<CompilerDiagnostic> errors) => new(null,
        [.. errors.OrderBy(error => error.Path, StringComparer.Ordinal).ThenBy(error => error.Code, StringComparer.Ordinal)
            .ThenBy(error => error.Message, StringComparer.Ordinal)]);

    private static (string Json, string Digest) Serialize(ServiceDefinition graph)
    {
        var utf8 = JsonSerializer.SerializeToUtf8Bytes(graph, CompilerJsonContext.Default.ServiceDefinition);
        return (Encoding.UTF8.GetString(utf8), PortablePlatform.Sha256Hex(utf8));
    }

    private static string ComputeDigest(ServiceDefinition graph) =>
        PortablePlatform.Sha256Hex(JsonSerializer.SerializeToUtf8Bytes(graph, CompilerJsonContext.Default.ServiceDefinition));

    private static void ResolveImports(
        ServiceDefinition graph,
        IReadOnlyDictionary<VersionedKey, ServiceDefinition>? modules,
        Dictionary<VersionedKey, ResolvedModule> resolved,
        HashSet<VersionedKey> visiting,
        List<CompilerDiagnostic> diagnostics)
    {
        foreach (var reference in graph.Imports)
        {
            var path = $"imports/{reference.Key.Name}:{reference.Key.Version}";
            if (resolved.TryGetValue(reference.Key, out var known))
            {
                if (!StringComparer.Ordinal.Equals(reference.Digest, known.Digest))
                {
                    diagnostics.Add(new("BF110", path, "The module was already resolved with a different digest."));
                }

                continue;
            }

            if (!visiting.Add(reference.Key))
            {
                diagnostics.Add(new("BF110", path, "The module import graph contains a cycle."));
                continue;
            }

            if (modules is null || !modules.TryGetValue(reference.Key, out var module))
            {
                diagnostics.Add(new("BF110", path, "The versioned module is unavailable."));
            }
            else
            {
                var normalized = GraphValidator.Normalize(module);
                var moduleErrors = new List<CompilerDiagnostic>();
                GraphValidator.Validate(normalized, moduleErrors);
                if (moduleErrors.Count > 0)
                {
                    diagnostics.AddRange(moduleErrors.Select(error => error with { Path = $"{path}/{error.Path}" }));
                }
                else
                {
                    var digest = ComputeDigest(normalized);
                    if (!StringComparer.Ordinal.Equals(reference.Key.Name, normalized.ServiceKey) ||
                        !StringComparer.Ordinal.Equals(reference.Digest, digest))
                    {
                        diagnostics.Add(new("BF110", path, "The imported module key and digest must match the supplied graph."));
                    }
                    else
                    {
                        ResolveImports(normalized, modules, resolved, visiting, diagnostics);
                        resolved.Add(reference.Key, new(reference.Key, digest, normalized));
                    }
                }
            }

            visiting.Remove(reference.Key);
        }
    }
}
