// =============================================================================
// <copyright file="GraphExport.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text;
#if STRATEGOS_ANALYZER
using Strategos.Generators.ServiceModel;
#else
using Strategos.Services;
#endif

#if STRATEGOS_ANALYZER
namespace Strategos.Generators.ServiceModel.Compilation;
#else
namespace Strategos.Services.Compilation;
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
            var scope = $"{table.Key.Name}.{table.Key.Version}";
            diagram.Append("  subgraph \"cluster_").Append(scope).Append("\" {\n");
            diagram.Append("    label=\"").Append(scope).Append("\";\n");
            foreach (var node in table.Nodes.Values.OrderBy(node => node.Key, StringComparer.Ordinal))
            {
                NodeId(diagram, scope, node.Key).Append(" [label=\"").Append(node.Key).Append(" · ").Append(node.Kind).Append("\"];\n");
            }

            foreach (var node in table.Nodes.Values.OrderBy(node => node.Key, StringComparer.Ordinal))
            {
                foreach (var edge in node.Edges.Where(edge => edge.Target is not null))
                {
                    NodeId(diagram, scope, node.Key).Append(" -> ");
                    NodeId(diagram, scope, edge.Target!).Append(" [label=\"").Append(edge.Label).Append("\"];\n");
                }
            }

            diagram.Append("  }\n");
        }

        return diagram.Append("}\n").ToString();
    }

    private static StringBuilder NodeId(StringBuilder diagram, string scope, string node) =>
        diagram.Append("    \"").Append(scope).Append('/').Append(node).Append('"');
}
