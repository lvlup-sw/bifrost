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
        Index(locations, graph.Pools, "pools", static pool => GraphValidator.DisplayId(pool.Key));
        Index(locations, graph.Jobs, "jobs", static job => Version(job.Key));
        Index(locations, graph.Schedules, "schedules", static schedule => $"{GraphValidator.DisplayId(schedule.Key)}:{schedule.Generation}");
        Index(locations, graph.Imports, "imports", static module => Version(module.Key));
        Index(locations, graph.RoleContracts, "roles", static role => role.Role.ToString(), "roleContracts");

        var pools = Items(graph.Pools);
        for (var index = 0; index < pools.Length; index++)
        {
            var pool = pools[index];
            var pointer = $"/pools/{index.ToString(CultureInfo.InvariantCulture)}";
            RegisterBinding(locations, signatures, "dispatcher", pool?.Tenant, $"{pointer}/tenant");
            RegisterBinding(locations, signatures, "dispatcher", pool?.FairnessKey, $"{pointer}/fairnessKey");
        }

        var schedules = Items(graph.Schedules);
        for (var index = 0; index < schedules.Length; index++)
        {
            RegisterBinding(locations, signatures, "dispatcher", schedules[index]?.Input, $"/schedules/{index.ToString(CultureInfo.InvariantCulture)}/input");
        }

        Index(locations, graph.Workflows, "workflows", static workflow => Version(workflow.Key));
        var workflows = Items(graph.Workflows);
        for (var index = 0; index < workflows.Length; index++)
        {
            IndexWorkflow(workflows[index], index, nodesMember, edgesMember, locations, signatures);
        }

        var attached = ImmutableArray.CreateBuilder<CompilerDiagnostic>(diagnostics.Length);
        for (var i = 0; i < diagnostics.Length; i++)
        {
            var diagnostic = diagnostics[i];
            attached.Add(diagnostic.Source?.JsonPointer is { Length: > 0 }
                ? diagnostic
                : diagnostic with { Source = Find(locations, diagnostic.Path) });
        }

        return attached.MoveToImmutable();
    }

    private static void IndexWorkflow(
        WorkflowDefinition? workflow,
        int index,
        string nodesMember,
        string edgesMember,
        Dictionary<string, string> locations,
        Dictionary<string, BindingReference> signatures)
    {
        if (workflow?.Key is null)
        {
            return;
        }

        var basePath = $"workflows/{Version(workflow.Key)}";
        var pointer = $"/workflows/{index.ToString(CultureInfo.InvariantCulture)}";
        Index(locations, workflow.Nodes, $"{basePath}/nodes", static node => GraphValidator.DisplayId(node.Key), $"{pointer}/{nodesMember}");
        var nodes = Items(workflow.Nodes);
        for (var nodeIndex = 0; nodeIndex < nodes.Length; nodeIndex++)
        {
            IndexWorkflowNode(nodes[nodeIndex], nodeIndex, basePath, pointer, nodesMember, edgesMember, locations, signatures);
        }
    }

    private static void IndexWorkflowNode(
        NodeDefinition? node,
        int nodeIndex,
        string basePath,
        string workflowPointer,
        string nodesMember,
        string edgesMember,
        Dictionary<string, string> locations,
        Dictionary<string, BindingReference> signatures)
    {
        if (node?.Key is null)
        {
            return;
        }

        var nodePath = $"{basePath}/nodes/{GraphValidator.DisplayId(node.Key)}";
        var nodePointer = $"{workflowPointer}/{nodesMember}/{nodeIndex.ToString(CultureInfo.InvariantCulture)}";
        Index(locations, node.Edges, $"{nodePath}/edges", static edge => GraphValidator.DisplayId(edge.Label), $"{nodePointer}/{edgesMember}");
        RegisterBinding(locations, signatures, "coordinator", node.Function, $"{nodePointer}/function");
        RegisterBinding(locations, signatures, "coordinator", node.Subworkflow?.Input, $"{nodePointer}/subworkflow/input");
        RegisterBinding(locations, signatures, "coordinator", node.Subworkflow?.Completion, $"{nodePointer}/subworkflow/completion");
        RegisterBinding(locations, signatures, "coordinator", node.Compensation?.Function, $"{nodePointer}/compensation/function");

        var edges = Items(node.Edges);
        for (var edgeIndex = 0; edgeIndex < edges.Length; edgeIndex++)
        {
            RegisterBinding(locations, signatures, "coordinator", edges[edgeIndex]?.Function, $"{nodePointer}/edges/{edgeIndex.ToString(CultureInfo.InvariantCulture)}/function");
        }

        if (node.Dispatch is { } dispatch)
        {
            RegisterDispatchLocations(dispatch, nodePath, nodePointer, locations, signatures);
        }

        if (node.Signal is not null)
        {
            RegisterSignalLocations(nodePath, nodePointer, locations);
        }
    }

    private static void RegisterDispatchLocations(
        DispatchDefinition dispatch,
        string nodePath,
        string nodePointer,
        Dictionary<string, string> locations,
        Dictionary<string, BindingReference> signatures)
    {
        RegisterBinding(locations, signatures, "coordinator", dispatch.Request, $"{nodePointer}/dispatch/request");
        RegisterBinding(locations, signatures, "coordinator", dispatch.Operation, $"{nodePointer}/dispatch/operation");
        RegisterBinding(locations, signatures, "coordinator", dispatch.Deadline, $"{nodePointer}/dispatch/deadline");
        locations[$"{nodePath}/job"] = $"{nodePointer}/dispatch/job";
        locations[$"{nodePath}/request"] = $"{nodePointer}/dispatch/request";
        locations[$"{nodePath}/operation"] = $"{nodePointer}/dispatch/operation";
        locations[$"{nodePath}/deadline"] = $"{nodePointer}/dispatch/deadline";
    }

    private static void RegisterSignalLocations(string nodePath, string nodePointer, Dictionary<string, string> locations)
    {
        locations[$"{nodePath}/signal"] = $"{nodePointer}/signal";
        locations[$"{nodePath}/signal/signalName"] = $"{nodePointer}/signal/signalName";
        locations[$"{nodePath}/signal/payloadSchema"] = $"{nodePointer}/signal/payloadSchema";
    }

    private static DeclarationSourceLocation Find(Dictionary<string, string> locations, string logicalPath)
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

    private static void RegisterBinding(
        Dictionary<string, string> locations,
        Dictionary<string, BindingReference> signatures,
        string role,
        BindingReference? binding,
        string pointer)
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

    private static void Index<T>(
        Dictionary<string, string> locations,
        ImmutableArray<T> items,
        string logical,
        Func<T, string?> key,
        string? pointer = null)
        where T : class
    {
        pointer ??= "/" + logical;
        locations[logical] = pointer;
        var resolved = Items(items);
        for (var index = 0; index < resolved.Length; index++)
        {
            var item = resolved[index];
            if (item is not null && key(item) is { } name)
            {
                locations[$"{logical}/{name}"] = $"{pointer}/{index.ToString(CultureInfo.InvariantCulture)}";
            }
        }
    }

    private static string? Version(VersionedKey? key) => key is null ? null : $"{key.Name}:{key.Version}";

    private static ImmutableArray<T> Items<T>(ImmutableArray<T> items) => items.IsDefault ? [] : items;
}
