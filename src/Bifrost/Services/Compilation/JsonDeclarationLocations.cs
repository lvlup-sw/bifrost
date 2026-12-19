// =============================================================================
// <copyright file="JsonDeclarationLocations.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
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

internal static class JsonDeclarationLocations
{
    internal static ImmutableArray<CompilerDiagnostic> Attach(
        ServiceDefinition graph, ImmutableArray<CompilerDiagnostic> diagnostics)
    {
        var locations = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["formatVersion"] = "/formatVersion",
            ["normalizationVersion"] = "/normalizationVersion",
            ["serviceKey"] = "/serviceKey",
            ["capabilities"] = "/requiredCapabilities",
            ["roles"] = "/roleContracts",
        };
        var signatures = new Dictionary<string, BindingReference>(StringComparer.Ordinal);
        var portable = graph.FormatVersion == CanonicalGraphJson.PortableFormatVersion;
        var nodesMember = portable ? "steps" : "nodes";
        var edgesMember = portable ? "routes" : "edges";
        Index(graph.Pools, "pools", pool => GraphValidator.DisplayId(pool.Key));
        Index(graph.Jobs, "jobs", job => Version(job.Key));
        Index(graph.Schedules, "schedules", schedule => $"{GraphValidator.DisplayId(schedule.Key)}:{schedule.Generation}");
        Index(graph.Imports, "imports", module => Version(module.Key));
        Index(graph.RoleContracts, "roles", role => role.Role.ToString(), "roleContracts");

        foreach (var (pool, index) in Items(graph.Pools).Select((pool, index) => (pool, index)))
        {
            var pointer = $"/pools/{index.ToString(CultureInfo.InvariantCulture)}";
            RegisterBinding("dispatcher", pool?.Tenant, $"{pointer}/tenant");
            RegisterBinding("dispatcher", pool?.FairnessKey, $"{pointer}/fairnessKey");
        }

        foreach (var (schedule, index) in Items(graph.Schedules).Select((schedule, index) => (schedule, index)))
        {
            RegisterBinding("dispatcher", schedule?.Input, $"/schedules/{index.ToString(CultureInfo.InvariantCulture)}/input");
        }

        Index(graph.Workflows, "workflows", workflow => Version(workflow.Key));
        foreach (var (workflow, index) in Items(graph.Workflows).Select((workflow, index) => (workflow, index)))
        {
            if (workflow?.Key is null)
            {
                continue;
            }

            var basePath = $"workflows/{Version(workflow.Key)}";
            var pointer = $"/workflows/{index.ToString(CultureInfo.InvariantCulture)}";
            Index(workflow.Nodes, $"{basePath}/nodes", node => GraphValidator.DisplayId(node.Key), $"{pointer}/{nodesMember}");
            foreach (var (node, nodeIndex) in Items(workflow.Nodes).Select((node, index) => (node, index)))
            {
                if (node?.Key is null)
                {
                    continue;
                }

                var nodePath = $"{basePath}/nodes/{GraphValidator.DisplayId(node.Key)}";
                var nodePointer = $"{pointer}/{nodesMember}/{nodeIndex.ToString(CultureInfo.InvariantCulture)}";
                Index(node.Edges, $"{nodePath}/edges", edge => GraphValidator.DisplayId(edge.Label), $"{nodePointer}/{edgesMember}");
                RegisterBinding("coordinator", node.Function, $"{nodePointer}/function");
                RegisterBinding("coordinator", node.Subworkflow?.Input, $"{nodePointer}/subworkflow/input");
                RegisterBinding("coordinator", node.Subworkflow?.Completion, $"{nodePointer}/subworkflow/completion");
                RegisterBinding("coordinator", node.Compensation?.Function, $"{nodePointer}/compensation/function");
                foreach (var (edge, edgeIndex) in Items(node.Edges).Select((edge, index) => (edge, index)))
                {
                    RegisterBinding("coordinator", edge?.Function, $"{nodePointer}/edges/{edgeIndex.ToString(CultureInfo.InvariantCulture)}/function");
                }

                if (node.Dispatch is { } dispatch)
                {
                    RegisterBinding("coordinator", dispatch.Request, $"{nodePointer}/dispatch/request");
                    RegisterBinding("coordinator", dispatch.Operation, $"{nodePointer}/dispatch/operation");
                    RegisterBinding("coordinator", dispatch.Deadline, $"{nodePointer}/dispatch/deadline");
                    foreach (var member in new[] { "job", "request", "operation", "deadline" })
                    {
                        locations[$"{nodePath}/{member}"] = $"{nodePointer}/dispatch/{member}";
                    }
                }

                if (node.Signal is not null)
                {
                    locations[$"{nodePath}/signal"] = $"{nodePointer}/signal";
                    locations[$"{nodePath}/signal/signalName"] = $"{nodePointer}/signal/signalName";
                    locations[$"{nodePath}/signal/payloadSchema"] = $"{nodePointer}/signal/payloadSchema";
                }
            }
        }

        return [.. diagnostics.Select(diagnostic => diagnostic.Source?.JsonPointer is { Length: > 0 }
            ? diagnostic
            : diagnostic with { Source = Find(diagnostic.Path) })];

        DeclarationSourceLocation Find(string logicalPath)
        {
            var parent = logicalPath;
            while (parent.Length > 0)
            {
                if (locations.TryGetValue(parent, out var pointer))
                {
                    var tail = logicalPath.Substring(parent.Length);
                    return new(null, null, null, pointer + tail);
                }

                var separator = parent.LastIndexOf('/');
                parent = separator < 0 ? string.Empty : parent.Substring(0, separator);
            }

            return new(null, null, null, string.Empty);
        }

        void RegisterBinding(string role, BindingReference? binding, string pointer)
        {
            if (binding?.Id is not { } id || GraphValidator.DisplayId(id) != id)
            {
                return;
            }

            var path = $"bindings/{role}/{id}";
            if (!signatures.TryGetValue(path, out var first))
            {
                signatures.Add(path, binding);
            }
            else if (!GraphValidator.SameSignature(first, binding) && !locations.ContainsKey(path))
            {
                locations.Add(path, pointer);
            }
        }

        void Index<T>(ImmutableArray<T> items, string logical, Func<T, string?> key, string? pointer = null) where T : class
        {
            pointer ??= "/" + logical;
            locations[logical] = pointer;
            foreach (var (item, index) in Items(items).Select((item, index) => (item, index)))
            {
                if (item is not null && key(item) is { } name)
                {
                    locations[$"{logical}/{name}"] = $"{pointer}/{index.ToString(CultureInfo.InvariantCulture)}";
                }
            }
        }
    }

    private static string? Version(VersionedKey? key) => key is null ? null : $"{key.Name}:{key.Version}";

    private static ImmutableArray<T> Items<T>(ImmutableArray<T> items) => items.IsDefault ? [] : items;
}
