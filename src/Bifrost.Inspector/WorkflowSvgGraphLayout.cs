// =============================================================================
// <copyright file="WorkflowSvgGraphLayout.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Net;
using System.Text;
using Bifrost.Buffers;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Inspector;

/// <summary>
/// Positioned node metadata produced by <see cref="WorkflowSvgGraphLayout"/>.
/// </summary>
/// <param name="Key">Stable workflow node key.</param>
/// <param name="Kind">Compiled node kind.</param>
/// <param name="IsEntry">Whether this node is the workflow entry point.</param>
/// <param name="Rank">Zero-based horizontal Sugiyama topological rank.</param>
/// <param name="Order">Zero-based vertical slot order within <paramref name="Rank"/>.</param>
/// <param name="X">Top-left X coordinate in SVG user units.</param>
/// <param name="Y">Top-left Y coordinate in SVG user units.</param>
/// <param name="Width">Card width in SVG user units.</param>
/// <param name="Height">Card height in SVG user units.</param>
/// <param name="Detail">Concise node subtitle (job key, grant, loop bound, or subworkflow).</param>
/// <param name="ActiveCount">Live active run count at this node.</param>
/// <param name="ParkedCount">Live parked approval count at this node.</param>
/// <param name="VisitCount">Cumulative visit count at this node.</param>
public sealed record WorkflowNodeLayout(
    string Key,
    NodeKind Kind,
    bool IsEntry,
    int Rank,
    int Order,
    double X,
    double Y,
    double Width,
    double Height,
    string Detail,
    int ActiveCount,
    int ParkedCount,
    long VisitCount);

/// <summary>
/// Positioned directed transition path produced by <see cref="WorkflowSvgGraphLayout"/>.
/// </summary>
/// <param name="Source">Source node key.</param>
/// <param name="Target">Target node key.</param>
/// <param name="Kind">Compiled edge disposition kind.</param>
/// <param name="Label">Transition label.</param>
/// <param name="IsBackEdge">Whether this transition closes a loop cycle.</param>
/// <param name="SvgPath">SVG <c>d</c> path geometry string.</param>
/// <param name="LabelX">Midpoint X coordinate for the edge pill.</param>
/// <param name="LabelY">Midpoint Y coordinate for the edge pill.</param>
public sealed record WorkflowEdgeLayout(
    string Source,
    string Target,
    EdgeKind Kind,
    string Label,
    bool IsBackEdge,
    string SvgPath,
    double LabelX,
    double LabelY);

/// <summary>
/// Deterministic layered Sugiyama layout computed from a compiled <see cref="WorkflowTransitionTable"/>.
/// </summary>
/// <param name="Workflow">Versioned workflow identity.</param>
/// <param name="EntryNode">Entry node key.</param>
/// <param name="Width">Total SVG viewBox width.</param>
/// <param name="Height">Total SVG viewBox height.</param>
/// <param name="Nodes">Deterministically ordered positioned nodes.</param>
/// <param name="Edges">Deterministically ordered positioned edges.</param>
public sealed record WorkflowGraphLayout(
    VersionedKey Workflow,
    string EntryNode,
    double Width,
    double Height,
    IReadOnlyList<WorkflowNodeLayout> Nodes,
    IReadOnlyList<WorkflowEdgeLayout> Edges);

/// <summary>
/// Computes deterministic Sugiyama layered node ranks, coordinates, and CSP-clean SVG markup
/// directly from <see cref="WorkflowTransitionTable"/>.
/// </summary>
public static class WorkflowSvgGraphLayout
{
    private const double NodeWidth = 216.0;
    private const double NodeHeight = 82.0;
    private const double HorizontalGap = 104.0;
    private const double VerticalGap = 44.0;
    private const double PaddingX = 48.0;
    private const double PaddingY = 56.0;
    private const double LoopBottomMargin = 72.0;

    // 1. Deterministic DFS from table.Entry to classify cycle-closing back-edges.
    //
    // 2. Longest-path topological layering over the acyclic forward DAG.
    //
    // Defensive fallback if an unexpected cycle remained.
    //
    // 3. Group by rank and run deterministic barycenter crossing minimization.
    //
    // 4. Coordinate assignment (left-to-right columns, vertically centered arms).
    //
    // 5. Edge path geometry (smooth cubic Bezier curves + non-overlapping loop back-arcs).

    /// <summary>
    /// Computes deterministic node ranks, vertical ordering, and curved SVG edge paths for a workflow transition table.
    /// </summary>
    /// <param name="table">The compiled workflow transition table.</param>
    /// <param name="runtime">Optional live node counts and active cursors.</param>
    /// <returns>The immutable positioned graph layout.</returns>
    public static WorkflowGraphLayout Compute(
        WorkflowTransitionTable table,
        InspectorWorkflowRuntimeSnapshot? runtime = null)
    {
        ArgumentNullException.ThrowIfNull(table);

        var sortedNodes = table.Nodes.Values
            .OrderBy(n => n.Key, StringComparer.Ordinal)
            .ToArray();

        if (sortedNodes.Length == 0)
        {
            return new WorkflowGraphLayout(table.Key, table.Entry, 320, 180, [], []);
        }

        var discovery = new Dictionary<string, int>(sortedNodes.Length, StringComparer.Ordinal);
        var rawEdges = DiscoverEdges(table, sortedNodes, discovery);

        var forwardOutgoing = new Dictionary<string, List<string>>(sortedNodes.Length, StringComparer.Ordinal);
        var forwardIncoming = new Dictionary<string, List<string>>(sortedNodes.Length, StringComparer.Ordinal);
        var inDegree = new Dictionary<string, int>(sortedNodes.Length, StringComparer.Ordinal);

        foreach (var node in sortedNodes)
        {
            forwardOutgoing[node.Key] = [];
            forwardIncoming[node.Key] = [];
            inDegree[node.Key] = 0;
        }

        foreach (var edge in rawEdges)
        {
            if (edge.IsBackEdge)
            {
                continue;
            }

            forwardOutgoing[edge.Source].Add(edge.Target);
            forwardIncoming[edge.Target].Add(edge.Source);
            inDegree[edge.Target] = inDegree[edge.Target] + 1;
        }

        var rank = new Dictionary<string, int>(sortedNodes.Length, StringComparer.Ordinal);
        foreach (var node in sortedNodes)
        {
            rank[node.Key] = 0;
        }

        var ready = new SortedSet<string>(Comparer<string>.Create((left, right) =>
        {
            int leftEntry = StringComparer.Ordinal.Equals(left, table.Entry) ? 0 : 1;
            int rightEntry = StringComparer.Ordinal.Equals(right, table.Entry) ? 0 : 1;
            if (leftEntry != rightEntry)
            {
                return leftEntry.CompareTo(rightEntry);
            }

            int cmp = discovery[left].CompareTo(discovery[right]);
            return cmp != 0 ? cmp : StringComparer.Ordinal.Compare(left, right);
        }));

        foreach (var node in sortedNodes)
        {
            if (inDegree[node.Key] == 0)
            {
                ready.Add(node.Key);
            }
        }

        var processed = new HashSet<string>(StringComparer.Ordinal);
        while (ready.Count > 0)
        {
            var current = ready.Min!;
            ready.Remove(current);
            processed.Add(current);

            foreach (var target in forwardOutgoing[current])
            {
                RelaxForwardEdge(inDegree, rank, ready, current, target);
            }
        }

        foreach (var node in sortedNodes)
        {
            if (!processed.Contains(node.Key))
            {
                rank[node.Key] = discovery[node.Key];
            }
        }

        int maxRank = rank.Values.Max();

        var layers = new List<string>[maxRank + 1];
        for (int r = 0; r <= maxRank; r++)
        {
            layers[r] = [];
        }

        foreach (var node in sortedNodes
            .OrderBy(n => discovery[n.Key])
            .ThenBy(n => n.Key, StringComparer.Ordinal))
        {
            layers[rank[node.Key]].Add(node.Key);
        }

        var slotIndex = new Dictionary<string, int>(sortedNodes.Length, StringComparer.Ordinal);
        UpdateSlotIndices(layers, slotIndex);

        for (int sweep = 0; sweep < 4; sweep++)
        {
            for (int r = 1; r <= maxRank; r++)
            {
                SortLayerByNeighbors(layers[r], forwardIncoming, slotIndex, discovery);
                UpdateLayerSlotIndex(layers[r], slotIndex);
            }

            for (int r = maxRank - 1; r >= 0; r--)
            {
                SortLayerByNeighbors(layers[r], forwardOutgoing, slotIndex, discovery);
                UpdateLayerSlotIndex(layers[r], slotIndex);
            }
        }

        int maxLayerCount = layers.Max(l => Math.Max(1, l.Count));
        double maxColumnHeight = (maxLayerCount * NodeHeight) + ((maxLayerCount - 1) * VerticalGap);
        double centerY = PaddingY + (maxColumnHeight / 2.0);
        bool hasBackEdges = rawEdges.Any(e => e.IsBackEdge);

        var nodeLayouts = new List<WorkflowNodeLayout>(sortedNodes.Length);
        var nodeMap = new Dictionary<string, WorkflowNodeLayout>(sortedNodes.Length, StringComparer.Ordinal);

        for (int r = 0; r <= maxRank; r++)
        {
            var layer = layers[r];
            double columnHeight = (layer.Count * NodeHeight) + (Math.Max(0, layer.Count - 1) * VerticalGap);
            double startY = centerY - (columnHeight / 2.0);
            double x = PaddingX + (r * (NodeWidth + HorizontalGap));

            for (int i = 0; i < layer.Count; i++)
            {
                string key = layer[i];
                var definition = table.Nodes[key];
                double y = startY + (i * (NodeHeight + VerticalGap));
                var live = runtime is not null && runtime.NodeCounts.TryGetValue(key, out var counts)
                    ? counts
                    : new InspectorNodeLiveCounts(0, 0, 0);

                var positioned = new WorkflowNodeLayout(
                    Key: key,
                    Kind: definition.Kind,
                    IsEntry: StringComparer.Ordinal.Equals(key, table.Entry),
                    Rank: r,
                    Order: i,
                    X: Math.Round(x, 2),
                    Y: Math.Round(y, 2),
                    Width: NodeWidth,
                    Height: NodeHeight,
                    Detail: FormatNodeDetail(definition),
                    ActiveCount: live.ActiveCount,
                    ParkedCount: live.ParkedCount,
                    VisitCount: live.VisitCount);

                nodeLayouts.Add(positioned);
                nodeMap[key] = positioned;
            }
        }

        var outgoingTotals = rawEdges
            .GroupBy(e => (e.Source, e.IsBackEdge))
            .ToDictionary(g => g.Key, g => g.Count());
        var outgoingSeen = new Dictionary<(string Source, bool IsBackEdge), int>();

        double lowestNodeBottom = nodeLayouts.Max(n => n.Y + n.Height);
        int backEdgeIndex = 0;
        var edgeLayouts = new List<WorkflowEdgeLayout>(rawEdges.Count);

        foreach (var edge in rawEdges)
        {
            var source = nodeMap[edge.Source];
            var target = nodeMap[edge.Target];
            var bucket = (edge.Source, edge.IsBackEdge);
            int idx = outgoingSeen.GetValueOrDefault(bucket);
            outgoingSeen[bucket] = idx + 1;
            int total = outgoingTotals[bucket];

            if (!edge.IsBackEdge)
            {
                double portOffset = total <= 1 ? 0.0 : ((idx - ((total - 1) / 2.0)) * 14.0);
                double x1 = source.X + source.Width;
                double y1 = source.Y + (source.Height / 2.0) + portOffset;
                double x2 = target.X;
                double y2 = target.Y + (target.Height / 2.0);
                double dx = Math.Max(48.0, (x2 - x1) * 0.48);

                string path = Fmt($"M {x1:0.##} {y1:0.##} C {x1 + dx:0.##} {y1:0.##}, {x2 - dx:0.##} {y2:0.##}, {x2:0.##} {y2:0.##}");
                double labelX = Math.Round((x1 + x2) / 2.0, 2);
                double labelY = Math.Round(((y1 + y2) / 2.0) - 8.0, 2);

                edgeLayouts.Add(new WorkflowEdgeLayout(
                    edge.Source,
                    edge.Target,
                    edge.Kind,
                    edge.Label,
                    IsBackEdge: false,
                    SvgPath: path,
                    LabelX: labelX,
                    LabelY: labelY));
            }
            else
            {
                double arcDepth = lowestNodeBottom + 38.0 + (backEdgeIndex * 26.0);
                backEdgeIndex++;

                double x1 = source.X + (source.Width * 0.5);
                double y1 = source.Y + source.Height;
                double x2 = target.X + (target.Width * 0.5);
                double y2 = target.Y + source.Height;

                string path = Fmt($"M {x1:0.##} {y1:0.##} C {x1:0.##} {arcDepth:0.##}, {x2:0.##} {arcDepth:0.##}, {x2:0.##} {y2:0.##}");
                double labelX = Math.Round((x1 + x2) / 2.0, 2);
                double labelY = Math.Round(arcDepth - 6.0, 2);

                edgeLayouts.Add(new WorkflowEdgeLayout(
                    edge.Source,
                    edge.Target,
                    edge.Kind,
                    edge.Label,
                    IsBackEdge: true,
                    SvgPath: path,
                    LabelX: labelX,
                    LabelY: labelY));
            }
        }

        double totalWidth = Math.Round((PaddingX * 2.0) + ((maxRank + 1) * NodeWidth) + (maxRank * HorizontalGap), 2);
        double totalHeight = Math.Round(
            (PaddingY * 2.0) + maxColumnHeight + (hasBackEdges ? LoopBottomMargin + (Math.Max(0, backEdgeIndex - 1) * 24.0) : 0.0),
            2);

        return new WorkflowGraphLayout(
            table.Key,
            table.Entry,
            totalWidth,
            totalHeight,
            nodeLayouts,
            edgeLayouts);

        static void RelaxForwardEdge(
            Dictionary<string, int> inDegree,
            Dictionary<string, int> rank,
            SortedSet<string> ready,
            string current,
            string target)
        {
            if (rank[current] + 1 > rank[target])
            {
                rank[target] = rank[current] + 1;
            }

            inDegree[target] = inDegree[target] - 1;
            if (inDegree[target] != 0)
            {
                return;
            }

            ready.Add(target);
        }
    }

    /// <summary>
    /// Computes the layout and renders a self-contained, CSP-clean (<c>default-src 'self'</c>) SVG document.
    /// </summary>
    /// <param name="table">The compiled workflow transition table.</param>
    /// <param name="runtime">Optional live node counts and active cursors.</param>
    /// <returns>Valid SVG markup string with zero inline style or script attributes.</returns>
    public static string RenderSvg(
        WorkflowTransitionTable table,
        InspectorWorkflowRuntimeSnapshot? runtime = null) =>
        RenderSvg(Compute(table, runtime));

    // Render edges beneath nodes.
    //
    // Render nodes with distinct NodeKind visuals, glyphs, and live visit/parked/cursor indicators.
    //
    // Kind glyph icon in top-left badge.
    //
    // Kind uppercase tag + Entry pill.
    //
    // Primary node key title.
    //
    // Subtitle / contract detail.
    //
    // Live visit / parked / active counter pill in top-right corner.

    /// <summary>
    /// Renders a precomputed <see cref="WorkflowGraphLayout"/> into CSP-clean SVG markup.
    /// </summary>
    /// <param name="layout">The computed workflow graph layout.</param>
    /// <returns>Valid SVG markup string with zero inline style or script attributes.</returns>
    public static string RenderSvg(WorkflowGraphLayout layout)
    {
        ArgumentNullException.ThrowIfNull(layout);

        var sb = new StringBuilder(4096);
        sb.Append(Fmt(
            $"<svg xmlns=\"http://www.w3.org/2000/svg\" class=\"bf-flow-svg\" viewBox=\"0 0 {layout.Width:0.##} {layout.Height:0.##}\" role=\"img\" aria-label=\"Workflow {Escape(layout.Workflow.Name)} v{layout.Workflow.Version} state flow graph\" data-workflow=\"{Escape(layout.Workflow.Name)}\" data-version=\"{layout.Workflow.Version}\">"));

        sb.Append("<defs>");
        sb.Append("<marker id=\"bf-arrow\" viewBox=\"0 0 10 10\" refX=\"9\" refY=\"5\" markerWidth=\"7\" markerHeight=\"7\" orient=\"auto-start-reverse\">");
        sb.Append("<path d=\"M 0 1.5 L 9 5 L 0 8.5 z\" class=\"bf-arrow-head\" />");
        sb.Append("</marker>");
        sb.Append("<marker id=\"bf-arrow-loop\" viewBox=\"0 0 10 10\" refX=\"9\" refY=\"5\" markerWidth=\"7\" markerHeight=\"7\" orient=\"auto-start-reverse\">");
        sb.Append("<path d=\"M 0 1.5 L 9 5 L 0 8.5 z\" class=\"bf-arrow-head-loop\" />");
        sb.Append("</marker>");
        sb.Append("</defs>");

        sb.Append("<g class=\"bf-edges\">");
        foreach (var edge in layout.Edges)
        {
            string kindClass = "bf-edge-" + edge.Kind.ToString().ToLowerInvariant();
            string loopClass = edge.IsBackEdge ? " bf-edge-back" : string.Empty;
            string marker = edge.IsBackEdge ? "url(#bf-arrow-loop)" : "url(#bf-arrow)";

            sb.Append(Fmt(
                $"<g class=\"bf-edge-group {kindClass}{loopClass}\" data-source=\"{Escape(edge.Source)}\" data-target=\"{Escape(edge.Target)}\" data-edge-kind=\"{edge.Kind}\" data-back-edge=\"{(edge.IsBackEdge ? "true" : "false")}\">"));
            sb.Append(Fmt(
                $"<path class=\"bf-edge-path\" stroke=\"#475569\" stroke-width=\"1.5\" d=\"{edge.SvgPath}\" fill=\"none\" marker-end=\"{marker}\" />"));

            if (!string.IsNullOrWhiteSpace(edge.Label))
            {
                string label = Truncate(edge.Label, 22);
                double pillWidth = Math.Max(44.0, (label.Length * 6.8) + 16.0);
                double pillX = edge.LabelX - (pillWidth / 2.0);
                double pillY = edge.LabelY - 10.0;

                sb.Append(Fmt(
                    $"<rect class=\"bf-edge-pill\" fill=\"#f8fafc\" x=\"{pillX:0.##}\" y=\"{pillY:0.##}\" width=\"{pillWidth:0.##}\" height=\"18\" rx=\"9\" />"));
                sb.Append(Fmt(
                    $"<text class=\"bf-edge-label\" x=\"{edge.LabelX:0.##}\" y=\"{edge.LabelY + 3:0.##}\" text-anchor=\"middle\">{Escape(label)}</text>"));
            }

            sb.Append("</g>");
        }

        sb.Append("</g>");

        sb.Append("<g class=\"bf-nodes\">");
        foreach (var node in layout.Nodes)
        {
            string kindSlug = node.Kind.ToString().ToLowerInvariant();
            string entryClass = node.IsEntry ? " bf-node-entry" : string.Empty;
            string activeClass = node.ActiveCount > 0 ? " bf-node-active" : string.Empty;
            string parkedClass = node.ParkedCount > 0 ? " bf-node-parked" : string.Empty;

            sb.Append(Fmt(
                $"<g class=\"bf-node bf-node-{kindSlug}{entryClass}{activeClass}{parkedClass}\" tabindex=\"0\" role=\"button\" data-node-key=\"{Escape(node.Key)}\" data-node-kind=\"{node.Kind}\" data-rank=\"{node.Rank}\" data-order=\"{node.Order}\" data-active-count=\"{node.ActiveCount}\" data-parked-count=\"{node.ParkedCount}\" data-visit-count=\"{node.VisitCount}\">"));

            if (node.ActiveCount > 0 || node.ParkedCount > 0)
            {
                sb.Append(Fmt(
                    $"<rect class=\"bf-cursor-pulse\" x=\"{node.X - 4:0.##}\" y=\"{node.Y - 4:0.##}\" width=\"{node.Width + 8:0.##}\" height=\"{node.Height + 8:0.##}\" rx=\"13\" fill=\"none\" />"));
            }

            double cornerRadius = node.Kind == NodeKind.End ? 22.0 : (node.Kind == NodeKind.Approval ? 12.0 : 9.0);
            sb.Append(Fmt(
                $"<rect class=\"bf-node-card\" fill=\"#f8fafc\" stroke=\"#64748b\" x=\"{node.X:0.##}\" y=\"{node.Y:0.##}\" width=\"{node.Width:0.##}\" height=\"{node.Height:0.##}\" rx=\"{cornerRadius:0.##}\" />"));
            sb.Append(Fmt(
                $"<rect class=\"bf-node-accent\" fill=\"#64748b\" x=\"{node.X:0.##}\" y=\"{node.Y:0.##}\" width=\"6\" height=\"{node.Height:0.##}\" rx=\"3\" />"));

            sb.Append(RenderKindGlyph(node.Kind, node.X + 16.0, node.Y + 14.0));

            string kindLabel = node.IsEntry ? $"{node.Kind.ToString().ToUpperInvariant()} · ENTRY" : node.Kind.ToString().ToUpperInvariant();
            sb.Append(Fmt(
                $"<text class=\"bf-node-kind\" x=\"{node.X + 36:0.##}\" y=\"{node.Y + 25:0.##}\">{Escape(kindLabel)}</text>"));

            sb.Append(Fmt(
                $"<text class=\"bf-node-title\" x=\"{node.X + 16:0.##}\" y=\"{node.Y + 47:0.##}\">{Escape(Truncate(node.Key, 24))}</text>"));

            sb.Append(Fmt(
                $"<text class=\"bf-node-detail\" x=\"{node.X + 16:0.##}\" y=\"{node.Y + 66:0.##}\">{Escape(Truncate(node.Detail, 26))}</text>"));

            if (node.ParkedCount > 0)
            {
                sb.Append(Fmt(
                    $"<rect class=\"bf-badge-parked\" fill=\"#fde68a\" x=\"{node.X + node.Width - 68:0.##}\" y=\"{node.Y + 11:0.##}\" width=\"56\" height=\"18\" rx=\"9\" />"));
                sb.Append(Fmt(
                    $"<text class=\"bf-badge-text\" x=\"{node.X + node.Width - 40:0.##}\" y=\"{node.Y + 23:0.##}\" text-anchor=\"middle\">WAIT {node.ParkedCount}</text>"));
            }
            else if (node.ActiveCount > 0)
            {
                sb.Append(Fmt(
                    $"<rect class=\"bf-badge-active\" fill=\"#bbf7d0\" x=\"{node.X + node.Width - 64:0.##}\" y=\"{node.Y + 11:0.##}\" width=\"52\" height=\"18\" rx=\"9\" />"));
                sb.Append(Fmt(
                    $"<text class=\"bf-badge-text\" x=\"{node.X + node.Width - 38:0.##}\" y=\"{node.Y + 23:0.##}\" text-anchor=\"middle\">RUN {node.ActiveCount}</text>"));
            }
            else if (node.VisitCount > 0)
            {
                sb.Append(Fmt(
                    $"<rect class=\"bf-badge-visit\" fill=\"#e2e8f0\" x=\"{node.X + node.Width - 54:0.##}\" y=\"{node.Y + 11:0.##}\" width=\"42\" height=\"18\" rx=\"9\" />"));
                sb.Append(Fmt(
                    $"<text class=\"bf-badge-visit-text\" x=\"{node.X + node.Width - 33:0.##}\" y=\"{node.Y + 23:0.##}\" text-anchor=\"middle\">{node.VisitCount}x</text>"));
            }

            sb.Append("</g>");
        }

        sb.Append("</g>");
        sb.Append("</svg>");
        return sb.ToString();
    }

    private static string RenderKindGlyph(NodeKind kind, double x, double y) =>
        kind switch
        {
            NodeKind.Dispatch => Fmt($"<path class=\"bf-node-glyph\" stroke=\"#475569\" d=\"M {x + 7:0.##} {y:0.##} L {x + 1:0.##} {y + 8:0.##} H {x + 6:0.##} L {x + 5:0.##} {y + 14:0.##} L {x + 12:0.##} {y + 6:0.##} H {x + 7:0.##} Z\" />"),
            NodeKind.Approval => Fmt($"<path class=\"bf-node-glyph\" stroke=\"#475569\" d=\"M {x + 6:0.##} {y:0.##} L {x + 12:0.##} {y + 3:0.##} V {y + 8:0.##} C {x + 12:0.##} {y + 11.5:0.##} {x + 9.5:0.##} {y + 13.5:0.##} {x + 6:0.##} {y + 14.5:0.##} C {x + 2.5:0.##} {y + 13.5:0.##} {x:0.##} {y + 11.5:0.##} {x:0.##} {y + 8:0.##} V {y + 3:0.##} Z\" />"),
            NodeKind.Fork => Fmt($"<path class=\"bf-node-glyph\" stroke=\"#475569\" d=\"M {x:0.##} {y + 7:0.##} H {x + 5:0.##} L {x + 11:0.##} {y + 2:0.##} M {x + 5:0.##} {y + 7:0.##} L {x + 11:0.##} {y + 12:0.##}\" fill=\"none\" stroke-width=\"2\" />"),
            NodeKind.Join => Fmt($"<path class=\"bf-node-glyph\" stroke=\"#475569\" d=\"M {x:0.##} {y + 2:0.##} L {x + 6:0.##} {y + 7:0.##} H {x + 12:0.##} M {x:0.##} {y + 12:0.##} L {x + 6:0.##} {y + 7:0.##}\" fill=\"none\" stroke-width=\"2\" />"),
            NodeKind.Branch => Fmt($"<polygon class=\"bf-node-glyph\" stroke=\"#475569\" points=\"{x + 6:0.##},{y:0.##} {x + 12:0.##},{y + 7:0.##} {x + 6:0.##},{y + 14:0.##} {x:0.##},{y + 7:0.##}\" />"),
            NodeKind.Loop => Fmt($"<path class=\"bf-node-glyph\" stroke=\"#475569\" d=\"M {x + 2:0.##} {y + 4:0.##} H {x + 10:0.##} V {y + 10:0.##} H {x + 2:0.##} Z\" fill=\"none\" stroke-width=\"2\" />"),
            NodeKind.Subworkflow => Fmt($"<rect class=\"bf-node-glyph\" stroke=\"#475569\" x=\"{x:0.##}\" y=\"{y + 2:0.##}\" width=\"12\" height=\"10\" rx=\"2\" fill=\"none\" stroke-width=\"2\" />"),
            NodeKind.Sleep => Fmt($"<path class=\"bf-node-glyph\" stroke=\"#475569\" d=\"M {x + 6:0.##} {y + 1.5:0.##} A 5.5 5.5 0 1 0 {x + 6:0.##} {y + 12.5:0.##} A 5.5 5.5 0 1 0 {x + 6:0.##} {y + 1.5:0.##} M {x + 6:0.##} {y + 4:0.##} V {y + 7:0.##} L {x + 8.5:0.##} {y + 8.5:0.##}\" fill=\"none\" stroke-width=\"1.8\" />"),
            NodeKind.Signal => Fmt($"<path class=\"bf-node-glyph\" stroke=\"#475569\" d=\"M {x + 1:0.##} {y + 7:0.##} L {x + 6:0.##} {y + 2:0.##} V {y + 5.5:0.##} H {x + 11:0.##} V {y + 8.5:0.##} H {x + 6:0.##} V {y + 12:0.##} Z\" fill=\"none\" stroke-width=\"1.8\" />"),
            NodeKind.End => Fmt($"<circle class=\"bf-node-glyph\" stroke=\"#475569\" cx=\"{x + 6:0.##}\" cy=\"{y + 7:0.##}\" r=\"5.5\" />"),
            _ => Fmt($"<circle class=\"bf-node-glyph\" stroke=\"#475569\" cx=\"{x + 6:0.##}\" cy=\"{y + 7:0.##}\" r=\"4.5\" fill=\"none\" stroke-width=\"2\" />"),
        };

    /// <summary>
    /// Visits edges in declaration order. A frame remembers the next edge of its node while a child is
    /// active. Only an edge to a node on the current path closes a cycle.
    /// </summary>
    private static List<(string Source, string Target, EdgeKind Kind, string Label, bool IsBackEdge)> DiscoverEdges(
        WorkflowTransitionTable table, NodeDefinition[] sortedNodes, Dictionary<string, int> discovery)
    {
        using var path = PooledArrayLease<(NodeDefinition Node, int NextEdge)>.Rent(sortedNodes.Length);
        var active = new HashSet<string>(StringComparer.Ordinal);
        var edges = new List<(string, string, EdgeKind, string, bool)>();
        if (table.Nodes.TryGetValue(table.Entry, out var entry))
        {
            Visit(entry);
        }

        foreach (var node in sortedNodes)
        {
            if (discovery.ContainsKey(node.Key)) continue;
            Visit(node);
        }

        return edges;

        void Visit(NodeDefinition root)
        {
            int depth = 0;
            Enter(root);
            while (depth != 0)
            {
                ref var frame = ref path[depth - 1];
                var node = frame.Node;
                if (node.Edges.IsDefault || frame.NextEdge == node.Edges.Length)
                {
                    active.Remove(node.Key);
                    depth--;
                    continue;
                }

                var edge = node.Edges[frame.NextEdge++];
                if (edge?.Target is not { } key || !table.Nodes.TryGetValue(key, out var target)) continue;
                edges.Add((node.Key, key, edge.Kind, edge.Label, active.Contains(key)));
                if (discovery.ContainsKey(key)) continue;
                Enter(target);
            }

            void Enter(NodeDefinition node)
            {
                discovery.Add(node.Key, discovery.Count);
                active.Add(node.Key);
                path[depth++] = (node, 0);
            }
        }
    }

    private static string FormatNodeDetail(NodeDefinition node) =>
        node.Kind switch
        {
            NodeKind.Dispatch when node.Edges.Any(edge => edge.Kind == EdgeKind.ReviewRequired && edge.Target is null) =>
                "review required: suspends",
            NodeKind.Dispatch when node.Dispatch is { } d => $"job: {d.Job.Name}@{d.Job.Version}",
            NodeKind.Approval when !string.IsNullOrWhiteSpace(node.ApprovalGrant) => $"grant: {node.ApprovalGrant}",
            NodeKind.Sleep when node.Timeout is { } delay => $"sleep: {delay}",
            NodeKind.Sleep when node.Function is { } delayFn => $"sleep: {delayFn.Id}",
            NodeKind.Signal when node.Signal is { } sig => $"signal: {sig.SignalName}",
            NodeKind.Loop when node.MaxIterations is { } max => $"max iterations: {max}",
            NodeKind.Subworkflow when node.Subworkflow is { } sub => $"flow: {sub.Workflow.Name}@{sub.Workflow.Version}",
            NodeKind.Join when !node.JoinSources.IsDefaultOrEmpty => $"awaits {node.JoinSources.Length} arms",
            NodeKind.Fork => $"{node.Edges.Length} parallel arms",
            NodeKind.Branch => $"{node.Edges.Length} guarded paths",
            NodeKind.Step when node.Function is { } fn => fn.Id,
            NodeKind.End when node.Emit is { } emit => $"emit: {emit.Projection.OutputSchema}",
            NodeKind.End => "terminal state",
            _ => node.Kind.ToString(),
        };

    private static void SortLayerByNeighbors(
        List<string> layer,
        Dictionary<string, List<string>> adjacency,
        Dictionary<string, int> slotIndex,
        Dictionary<string, int> discovery)
    {
        if (layer.Count <= 1)
        {
            return;
        }

        var scores = new Dictionary<string, double>(layer.Count, StringComparer.Ordinal);
        foreach (var key in layer)
        {
            var neighbors = adjacency[key];
            scores[key] = neighbors.Count == 0 ? slotIndex[key] : AverageSlot(slotIndex, neighbors);
        }

        layer.Sort((left, right) =>
        {
            int cmp = scores[left].CompareTo(scores[right]);
            if (cmp != 0)
            {
                return cmp;
            }

            cmp = discovery[left].CompareTo(discovery[right]);
            return cmp != 0 ? cmp : StringComparer.Ordinal.Compare(left, right);
        });

        static double AverageSlot(Dictionary<string, int> slotIndex, List<string> neighbors)
        {
            double sum = 0.0;
            foreach (var n in neighbors)
            {
                sum += slotIndex[n];
            }

            return sum / neighbors.Count;
        }
    }

    private static void UpdateSlotIndices(List<string>[] layers, Dictionary<string, int> slotIndex)
    {
        foreach (var layer in layers)
        {
            UpdateLayerSlotIndex(layer, slotIndex);
        }
    }

    private static void UpdateLayerSlotIndex(List<string> layer, Dictionary<string, int> slotIndex)
    {
        for (int i = 0; i < layer.Count; i++)
        {
            slotIndex[layer[i]] = i;
        }
    }

    private static string Truncate(string value, int maxLength) =>
        value.Length <= maxLength ? value : string.Concat(value.AsSpan(0, maxLength - 1), "…");

    private static string Escape(string value) => WebUtility.HtmlEncode(value);

    private static string Fmt(FormattableString value) => FormattableString.Invariant(value);
}
