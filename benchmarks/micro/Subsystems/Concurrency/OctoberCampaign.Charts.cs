// =============================================================================
// <copyright file="OctoberCampaign.Charts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Xml.Linq;
using static System.FormattableString;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

internal sealed partial class OctoberCampaign
{
    private static readonly XNamespace Svg = "http://www.w3.org/2000/svg";
    private static readonly string[] PanelNames = ["Uniform mixed 50/50", "Split producer / consumer", "Narrow key range", "Drain"];
    private static readonly string[] Palette = ["#2a78d6", "#eb6834", "#1baf7a"];

    private static Trace TraceOf(string name, string color, IEnumerable<int> xs, Func<int, Measurements> values, bool dashed = false) =>
        new(name, color, xs.Select(x =>
        {
            var m = values(x);
            return new Point(x, m.Mean, m.Values.Min(), m.Values.Max());
        }).ToArray(), dashed);

    private void WriteCharts()
    {
        using var stream = typeof(OctoberCampaign).Assembly.GetManifestResourceStream("OctoberChartTitles.json")
            ?? throw new InvalidOperationException("Missing embedded resource 'OctoberChartTitles.json'.");
        using var titles = JsonDocument.Parse(stream);
        foreach (var info in titles.RootElement.EnumerateObject())
        {
            var chart = info.Name;
            if (chart == "doubling") Csv("doubling", doubling.Rows);
            var panels = Panels(chart);
            int cols = Math.Min(2, panels.Length), rows = (panels.Length + cols - 1) / cols;
            int width = cols * 540, height = (rows * 345) + 115;
            string title = info.Value.GetProperty("title").GetString()!;
            string description = info.Value.GetProperty("description").GetString()!;
            var root = new XElement(Svg + "svg", A("viewBox", $"0 0 {width} {height}"), A("role", "img"), A("aria-labelledby", chart + "-title " + chart + "-desc"),
                A("font-family", "DejaVu Sans, sans-serif"), new XElement(Svg + "title", A("id", chart + "-title"), info.Value.GetProperty("alt").GetString()),
                new XElement(Svg + "desc", A("id", chart + "-desc"), description), Rect(0, 0, width, height, "#fcfcfb"), TextAt(16, 31, title, 20, "start"));
            for (int i = 0; i < panels.Length; i++) Draw(root, panels[i], chart, (i % cols) * 540, (i / cols) * 345);
            root.Add(TextAt(12, height - 30, info.Value.GetProperty("caption").GetString()!, 8, "start"));
            File.WriteAllText(Path.Combine(destination, chart + ".svg"), root.ToString() + "\n");
        }
    }

    private Panel[] Panels(string chart)
    {
        if (chart == "doubling")
        {
            return [new("Per-doubling scaling: uniform mixed workload", [TraceOf("Throughput multiplier", Palette[0], Threads[1..], t => doubling.Find(t / 2, t))], [("Ideal doubling", 2d)])];
        }

        if (chart == "pair-latency")
        {
            return [new(
                "Value-element pair latency, including sparse population 10",
                [
                    TraceOf("Relaxed MultiQueue", Palette[0], Pops, p => latency.Find("latency", "MultiQueue_EnqueueDequeue_Int", p, 0)),
                    TraceOf("Synchronized BCL", Palette[1], Pops, p => latency.Find("latency", "Locking_EnqueueDequeue_Int", p, 0)),
                ],
                [])];
        }

        if (chart == "buffered-latency")
        {
            return [
                BuildBufferedLatencyPanel("Value", "Value element: int / int"),
                BuildBufferedLatencyPanel("Reference", "Reference element: string / long"),
            ];
        }

        var result = new Panel[Workloads.Length];
        for (int i = 0; i < Workloads.Length; i++)
        {
            result[i] = BuildWorkloadPanel(chart, Workloads[i], PanelNames[i]);
        }

        return result;
    }

    private Panel BuildBufferedLatencyPanel(string prefix, string title) =>
        new(
            title,
            [
                TraceOf("Buffer 0", Palette[0], Pops, p => latency.Find("buffered-latency", "Buffered_EnqueueDequeue_" + prefix + "Element", p, 0)),
                TraceOf("Buffer 16", Palette[1], Pops, p => latency.Find("buffered-latency", "Buffered_EnqueueDequeue_" + prefix + "Element", p, 16)),
            ],
            []);

    private Panel BuildWorkloadPanel(string chart, string workload, string panelName)
    {
        var traces = new List<Trace>();
        var refs = new List<(string Name, double Y)>();
        switch (chart)
        {
            case "scaling":
                AddScalingTraces(traces, workload);
                break;
            case "buffering":
                AddBufferingTraces(traces, workload);
                break;
            case "stickiness":
                AddStickinessTraces(traces, refs, workload);
                break;
            default:
                traces.Add(TraceOf("Relaxed / synchronized BCL", Palette[0], Threads, t => ratios.Find(workload, t)));
                refs.Add(("Parity", 1));
                break;
        }

        return new Panel(panelName, traces.ToArray(), refs.ToArray());
    }

    private void AddScalingTraces(List<Trace> traces, string workload)
    {
        foreach (var (target, name, color) in new[] { ("MultiQueueRelaxed", "Relaxed MultiQueue", Palette[0]), ("LockingBaseline", "Synchronized BCL", Palette[1]), ("MultiQueueDequeueMin", "Best-observed scan", Palette[2]) })
        {
            traces.Add(TraceOf(name, color, Threads, t => server.Find("scaling", target, workload, t, 1, 0)));
        }
    }

    private void AddBufferingTraces(List<Trace> traces, string workload)
    {
        foreach (var (capacity, color) in new[] { (0, Palette[0]), (16, Palette[1]) })
        {
            traces.Add(TraceOf($"Buffer {capacity}", color, Threads, t => server.Find("buffered", "MultiQueueRelaxed", workload, t, 1, capacity)));
        }
    }

    private void AddStickinessTraces(List<Trace> traces, List<(string Name, double Y)> refs, string workload)
    {
        foreach (int threads in new[] { 1, 2 })
        {
            traces.Add(TraceOf($"Relaxed {threads}T", Palette[0], [1, 2, 4, 8], s => server.Find("stickiness", "MultiQueueRelaxed", workload, threads, s, 0), threads == 2));
            refs.Add(($"BCL {threads}T", server.Find("scaling", "LockingBaseline", workload, threads, 1, 0).Mean));
        }
    }

    private static void Draw(XElement root, Panel panel, string chart, int offsetX, int offsetY)
    {
        int left = offsetX + 78, right = offsetX + 515, top = offsetY + 100, bottom = offsetY + 302;
        bool logY = chart == "speedup", bar = chart == "doubling";
        var points = panel.Traces.SelectMany(t => t.Points).ToArray();
        var (min, max) = VerticalLimits(points, panel, chart);
        double minX = points.Min(p => p.X), maxX = points.Max(p => p.X);
        double leftBound = bar ? -0.575 : Math.Log2(minX) - (0.05 * Math.Log2(maxX / minX));
        double rightBound = bar ? 6.575 : Math.Log2(maxX) + (0.05 * Math.Log2(maxX / minX));
        double X(int x) => left + ((right - left) * ((bar ? Math.Log2(x) - 1 : Math.Log2(x)) - leftBound) / (rightBound - leftBound));
        double Y(double y) => bottom - ((bottom - top) * (logY ? Math.Log2(y / min) / Math.Log2(max / min) : (y - min) / (max - min)));
        var group = new XElement(Svg + "g", A("data-panel", panel.Name), A("data-xscale", bar ? "category" : "log"), A("data-yscale", logY ? "log" : "linear"),
            A("data-xmin", bar ? leftBound : Math.Pow(2, leftBound)), A("data-xmax", bar ? rightBound : Math.Pow(2, rightBound)), A("data-ymin", min), A("data-ymax", max));
        root.Add(group);
        group.Add(TextAt(left, top - 34, panel.Name, 14, "start"));
        if (chart is "scaling" or "speedup" or "buffering") group.Add(Rect(X(64), top, X(128) - X(64), bottom - top, "#e7e6e1"));
        int divisions = chart is "doubling" or "pair-latency" or "buffered-latency" ? 9 : 8;
        double rawStep = (max - min) / divisions;
        double magnitude = Math.Pow(10, Math.Floor(Math.Log10(rawStep)));
        double step = new[] { 1d, 2, 2.5, 5, 10 }.Select(v => v * magnitude).First(v => v >= rawStep);
        int precision = 0;
        while (precision < 12 && Math.Abs(Math.Round(step * Math.Pow(10, precision)) - (step * Math.Pow(10, precision))) > 1e-8) precision++;
        var ticks = logY ? Enumerable.Range(-3, 12).Select(i => Math.Pow(2, i)).Where(v => v >= min && v <= max)
            : Enumerable.Range((int)Math.Ceiling(min / step), (int)Math.Floor(max / step) - (int)Math.Ceiling(min / step) + 1).Select(i => i * step);
        foreach (double v in ticks)
        {
            var label = TextAt(left - 6, Y(v) + 3, CampaignSvg.Number(v, logY ? "G" : $"F{precision}") + (logY ? "×" : ""), 9, "end");
            label.Add(A("data-ytick", v));
            group.Add(Line(left, Y(v), right, Y(v), "#deddd8"), label);
        }

        string xLabel = chart switch { "doubling" => "Thread-count increase", "stickiness" => "Stickiness", "pair-latency" or "buffered-latency" => "Fixed queue population", _ => "Threads" };
        string yLabel = chart switch { "speedup" => "Relaxed / synchronized BCL", "doubling" => "Throughput multiplier", "pair-latency" => "Nanoseconds / enqueue–dequeue pair", "buffered-latency" => "Nanoseconds / pair", _ => "Million operations / second" };
        group.Add(TextAt((left + right) / 2d, bottom + 38, xLabel, 11));
        var vertical = TextAt(left - 50, (top + bottom) / 2d, yLabel, 10);
        vertical.Add(A("transform", Invariant($"rotate(-90 {left - 50},{(top + bottom) / 2d})")));
        group.Add(vertical);
        foreach (int x in points.Select(p => p.X).Distinct().Order())
        {
            string tick = bar ? $"{x / 2} → {x}" : x switch { 1000 => "1k", 100000 => "100k", 1000000 => "1M", _ => x.ToString(System.Globalization.CultureInfo.InvariantCulture) };
            var label = TextAt(X(x), bottom + 16, tick, 9);
            label.Add(A("data-xtick", bar ? Math.Log2(x) - 1 : x));
            group.Add(label);
        }

        if (offsetX == 0 && offsetY == 0 && chart != "speedup")
        {
            DrawLegend(group, panel, chart, bar, left, top);
        }

        foreach (var trace in panel.Traces)
        {
            DrawTrace(group, trace, bar, bottom, X, Y);
        }

        int referenceIndex = 0;
        foreach (var (name, value) in panel.References)
        {
            var line = Line(left, Y(value), right, Y(value), "#52514e");
            if (chart != "stickiness" || referenceIndex > 0) line.Add(A("stroke-dasharray", "6 3"));
            if (chart == "stickiness") line.SetAttributeValue("stroke", Palette[1]);
            referenceIndex++;
            line.Add(A("data-reference", name), A("data-value", value));
            group.Add(line);
        }
    }

    private static void DrawLegend(XElement group, Panel panel, string chart, bool bar, int left, int top)
    {
        int legendX = left;
        var legends = panel.References.Select(r => (r.Name, Color: chart == "stickiness" ? Palette[1] : "#52514e"))
            .Concat(panel.Traces.Where(_ => !bar).Select(t => (t.Name, t.Color)));
        foreach (var (name, color) in legends)
        {
            var label = TextAt(legendX, top - 12, name, 9, "start");
            label.SetAttributeValue("fill", color);
            label.Add(A("data-legend", name));
            group.Add(label);
            legendX += (name.Length * 5) + 18;
        }
    }

    private static void DrawTrace(XElement group, Trace trace, bool bar, int bottom, Func<int, double> mapX, Func<double, double> mapY)
    {
        var series = new XElement(Svg + "g", A("data-series", trace.Name));
        group.Add(series);
        if (!bar)
        {
            AddTracePolyline(series, trace, mapX, mapY);
        }

        foreach (var p in trace.Points)
        {
            DrawTracePoint(series, trace, p, bar, bottom, mapX, mapY);
        }
    }

    private static void AddTracePolyline(XElement series, Trace trace, Func<int, double> mapX, Func<double, double> mapY)
    {
        var coords = trace.Points.Select(p => Invariant($"{mapX(p.X):F3},{mapY(p.Mean):F3}"));
        var path = new XElement(Svg + "polyline", A("fill", "none"), A("stroke", trace.Color), A("points", string.Join(' ', coords)));
        if (trace.Dashed)
        {
            path.Add(A("stroke-dasharray", "5 3"));
        }

        series.Add(path);
    }

    private static void DrawTracePoint(XElement series, Trace trace, Point p, bool bar, int bottom, Func<int, double> mapX, Func<double, double> mapY)
    {
        double x = mapX(p.X), mean = mapY(p.Mean), low = mapY(p.Min), high = mapY(p.Max);
        var point = new XElement(Svg + "g", A("data-x", p.X), A("data-mean", p.Mean), A("data-min", p.Min), A("data-max", p.Max));
        series.Add(point);
        if (bar)
        {
            point.Add(Rect(x - 12, mean, 24, bottom - mean, trace.Color));
        }

        point.Add(Line(x, low, x, high, trace.Color), Line(x - 3, low, x + 3, low, trace.Color), Line(x - 3, high, x + 3, high, trace.Color));
        if (bar)
        {
            return;
        }

        var marker = trace.Name switch
        {
            "Best-observed scan" => new XElement(Svg + "polygon", A("points", Invariant($"{x:F3},{mean - 4:F3} {x + 4:F3},{mean:F3} {x:F3},{mean + 4:F3} {x - 4:F3},{mean:F3}")), A("fill", trace.Color)),
            "Buffer 16" or "Synchronized BCL" or "Relaxed 2T" => Rect(x - 3, mean - 3, 6, 6, trace.Color),
            _ => new XElement(Svg + "circle", A("cx", x), A("cy", mean), A("r", 3), A("fill", trace.Color)),
        };
        point.Add(marker);
    }

    private static (double Min, double Max) VerticalLimits(Point[] points, Panel panel, string chart)
    {
        double low = points.Min(p => p.Min), high = points.Max(p => p.Max);
        double margin = (high - low) * 0.05;
        if (margin == 0) margin = high * 0.05;
        double min = low - margin, max = high + margin;
        foreach (var (_, value) in panel.References)
        {
            low = Math.Min(low, value);
            high = Math.Max(high, value);
            if (value >= min && value <= max)
            {
                continue;
            }

            margin = (high - low) * 0.05;
            min = low - margin;
            max = high + margin;
        }

        return chart switch
        {
            "pair-latency" => (min, max),
            "doubling" => (0, Math.Max(2.2, points.Max(p => p.Max) * 1.15)),
            "speedup" => (Math.Min(0.5, points.Min(p => p.Min) * 0.8), max),
            _ => (0, max),
        };
    }

    private static XAttribute A(string key, object value) => new(key, value);
    private static XElement Line(double x1, double y1, double x2, double y2, string color) => new(Svg + "line", A("x1", x1), A("y1", y1), A("x2", x2), A("y2", y2), A("stroke", color));
    private static XElement Rect(double x, double y, double width, double height, string color) => new(Svg + "rect", A("x", x), A("y", y), A("width", width), A("height", height), A("fill", color));
    private static XElement TextAt(double x, double y, string text, int size, string anchor = "middle") => new(Svg + "text", A("x", x), A("y", y), A("font-size", size), A("text-anchor", anchor), A("fill", "#242424"), text);

    private sealed record Point(int X, double Mean, double Min, double Max);
    private sealed record Trace(string Name, string Color, Point[] Points, bool Dashed);
    private sealed record Panel(string Name, Trace[] Traces, (string Name, double Y)[] References);
}
