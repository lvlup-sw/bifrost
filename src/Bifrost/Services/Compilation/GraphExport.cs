// =============================================================================
// <copyright file="GraphExport.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text;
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

/// <summary>Renders a diagram directly from the authoritative compiled workflow transitions.</summary>
public static class GraphExport
{
    /// <summary>Produces a Graphviz DOT representation with workflow clusters and labelled edges.</summary>
    public static string ToDot(CompiledService service)
    {
        PortablePlatform.ThrowIfNull(service, nameof(service));
        var diagram = new StringBuilder("digraph Bifrost {\n  rankdir=LR;\n");
        foreach (var table in service.Transitions)
        {
            WriteTableCluster(diagram, table);
        }

        return diagram.Append("}\n").ToString();
    }

    private static void WriteTableCluster(StringBuilder diagram, WorkflowTransitionTable table)
    {
        var scope = $"{table.Key.Name}.{table.Key.Version}";
        diagram.Append("  subgraph \"cluster_").Append(scope).Append("\" {\n");
        diagram.Append("    label=\"").Append(scope).Append("\";\n");
        var orderedNodes = table.Nodes.Values.OrderBy(static node => node.Key, StringComparer.Ordinal).ToArray();
        foreach (var node in orderedNodes)
        {
            NodeId(diagram, scope, node.Key).Append(" [label=\"").Append(node.Key).Append(" · ").Append(node.Kind).Append("\"];\n");
        }

        foreach (var node in orderedNodes)
        {
            WriteNodeEdges(diagram, scope, node);
        }

        diagram.Append("  }\n");
    }

    private static void WriteNodeEdges(StringBuilder diagram, string scope, NodeDefinition node)
    {
        foreach (var edge in node.Edges)
        {
            if (edge.Target is not { } target)
            {
                continue;
            }

            NodeId(diagram, scope, node.Key).Append(" -> ");
            NodeId(diagram, scope, target).Append(" [label=\"").Append(edge.Label).Append("\"];\n");
        }
    }

    private static StringBuilder NodeId(StringBuilder diagram, string scope, string node) =>
        diagram.Append("    \"").Append(scope).Append('/').Append(node).Append('"');
}
