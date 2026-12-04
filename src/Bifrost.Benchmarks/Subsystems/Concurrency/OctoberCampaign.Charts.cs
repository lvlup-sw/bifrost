// =============================================================================
// <copyright file="OctoberCampaign.Charts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Xml.Linq;
using static System.FormattableString;

namespace Strategos.Benchmarks.Subsystems.Concurrency;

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
        using var stream = typeof(OctoberCampaign).Assembly.GetManifestResourceStream("OctoberChartTitles.json")!;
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
        if (chart == "doubling") return [new("Per-doubling scaling: uniform mixed workload", [TraceOf("Throughput multiplier", Palette[0], Threads[1..], t => doubling.Find(t / 2, t))], [("Ideal doubling", 2d)])];
        if (chart == "pair-latency")
        {
            return [new("Value-element pair latency, including sparse population 10",
            [TraceOf("Relaxed MultiQueue", Palette[0], Pops, p => latency.Find("latency", "MultiQueue_EnqueueDequeue_Int", p, 0)),
             TraceOf("Synchronized BCL", Palette[1], Pops, p => latency.Find("latency", "Locking_EnqueueDequeue_Int", p, 0))], [])];
        }

        if (chart == "buffered-latency")
        {
            return new[] { ("Value", "Value element: int / int"), ("Reference", "Reference element: string / long") }.Select(pair =>
            new Panel(pair.Item2, new[] { 0, 16 }.Select((c, i) => TraceOf($"Buffer {c}", Palette[i], Pops, p => latency.Find("buffered-latency", "Buffered_EnqueueDequeue_" + pair.Item1 + "Element", p, c))).ToArray(), [])).ToArray();
        }

        return Workloads.Select((w, i) =>
        {
            var traces = new List<Trace>();
            var refs = new List<(string Name, double Y)>();
            if (chart == "scaling")
            {
                foreach (var (target, name, color) in new[] { ("MultiQueueRelaxed", "Relaxed MultiQueue", Palette[0]), ("LockingBaseline", "Synchronized BCL", Palette[1]), ("MultiQueueDequeueMin", "Best-observed scan", Palette[2]) })
                    traces.Add(TraceOf(name, color, Threads, t => server.Find("scaling", target, w, t, 1, 0)));
            }
            else if (chart == "buffering")
            {
                foreach (var (capacity, color) in new[] { (0, Palette[0]), (16, Palette[1]) })
                    traces.Add(TraceOf($"Buffer {capacity}", color, Threads, t => server.Find("buffered", "MultiQueueRelaxed", w, t, 1, capacity)));
            }
            else if (chart == "stickiness")
            {
                foreach (int threads in new[] { 1, 2 })
                {
                    traces.Add(TraceOf($"Relaxed {threads}T", Palette[0], [1, 2, 4, 8], s => server.Find("stickiness", "MultiQueueRelaxed", w, threads, s, 0), threads == 2));
                    refs.Add(($"BCL {threads}T", server.Find("scaling", "LockingBaseline", w, threads, 1, 0).Mean));
                }
            }
            else
            {
                traces.Add(TraceOf("Relaxed / synchronized BCL", Palette[0], Threads, t => ratios.Find(w, t)));
                refs.Add(("Parity", 1));
            }

            return new Panel(PanelNames[i], traces.ToArray(), refs.ToArray());
        }).ToArray();
    }

    private static void Draw(XElement root, Panel panel, string chart, int offsetX, int offsetY)
    {
        int left = offsetX + 78, right = offsetX + 515, top = offsetY + 100, bottom = offsetY + 302;
        bool logY = chart == "speedup", bar = chart == "doubling";
        var points = panel.Traces.SelectMany(t => t.Points).ToArray();
        double max = Math.Max(points.Max(p => p.Max), panel.References.Select(r => r.Y).DefaultIfEmpty(0).Max()) * 1.1;
        double min = logY ? Math.Min(0.5, points.Min(p => p.Min) * 0.8) : 0;
        int minX = points.Min(p => p.X), maxX = points.Max(p => p.X);
        double X(int x)
        {
            double fraction = Math.Log2((double)x / minX) / Math.Log2((double)maxX / minX);
            return bar ? left + 20 + ((right - left - 40) * fraction) : left + ((right - left) * fraction);
        }

        double Y(double y) => bottom - ((bottom - top) * (logY ? Math.Log2(y / min) / Math.Log2(max / min) : y / max));
        var group = new XElement(Svg + "g", A("data-panel", panel.Name), A("data-xscale", bar ? "category" : "log"), A("data-yscale", logY ? "log" : "linear"));
        root.Add(group);
        group.Add(TextAt(left, top - 34, panel.Name, 14, "start"));
        if (chart is "scaling" or "speedup" or "buffering") group.Add(Rect(X(64), top, X(128) - X(64), bottom - top, "#e7e6e1"));
        var ticks = logY ? Enumerable.Range(-3, 12).Select(i => Math.Pow(2, i)).Where(v => v >= min && v <= max) : Enumerable.Range(0, 5).Select(i => max * i / 4);
        foreach (double v in ticks)
        {
            group.Add(Line(left, Y(v), right, Y(v), "#deddd8"), TextAt(left - 6, Y(v) + 3, v.ToString("0.###", System.Globalization.CultureInfo.InvariantCulture) + (logY ? "×" : ""), 9, "end"));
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
            group.Add(TextAt(X(x), bottom + 16, tick, 9));
        }

        int legendX = left;
        foreach (var trace in panel.Traces)
        {
            var series = new XElement(Svg + "g", A("data-series", trace.Name));
            group.Add(series);
            var legend = TextAt(legendX, top - 12, trace.Name, 9, "start");
            legend.SetAttributeValue("fill", trace.Color);
            group.Add(legend);
            legendX += (trace.Name.Length * 5) + 18;
            if (!bar)
            {
                var path = new XElement(Svg + "polyline", A("fill", "none"), A("stroke", trace.Color), A("points", string.Join(' ', trace.Points.Select(p => Invariant($"{X(p.X):F3},{Y(p.Mean):F3}")))));
                if (trace.Dashed) path.Add(A("stroke-dasharray", "5 3"));
                series.Add(path);
            }

            foreach (var p in trace.Points)
            {
                double x = X(p.X), mean = Y(p.Mean), low = Y(p.Min), high = Y(p.Max);
                var point = new XElement(Svg + "g", A("data-x", p.X), A("data-mean", p.Mean), A("data-min", p.Min), A("data-max", p.Max));
                series.Add(point);
                if (bar) point.Add(Rect(x - 12, mean, 24, bottom - mean, trace.Color));
                point.Add(Line(x, low, x, high, trace.Color), Line(x - 3, low, x + 3, low, trace.Color), Line(x - 3, high, x + 3, high, trace.Color));
                if (!bar)
                {
                    var marker = trace.Name switch
                    {
                        "Best-observed scan" => new XElement(Svg + "polygon", A("points", Invariant($"{x:F3},{mean - 4:F3} {x + 4:F3},{mean:F3} {x:F3},{mean + 4:F3} {x - 4:F3},{mean:F3}")), A("fill", trace.Color)),
                        "Buffer 16" or "Synchronized BCL" or "Relaxed 2T" => Rect(x - 3, mean - 3, 6, 6, trace.Color),
                        _ => new XElement(Svg + "circle", A("cx", x), A("cy", mean), A("r", 3), A("fill", trace.Color)),
                    };
                    point.Add(marker);
                }
            }
        }

        int referenceIndex = 0;
        foreach (var (name, value) in panel.References)
        {
            var line = Line(left, Y(value), right, Y(value), "#52514e");
            if (chart != "stickiness" || referenceIndex > 0) line.Add(A("stroke-dasharray", "6 3"));
            if (chart == "stickiness") line.SetAttributeValue("stroke", Palette[1]);
            referenceIndex++;
            line.Add(A("data-reference", name), A("data-value", value));
            group.Add(line, TextAt(right, Y(value) - 4, name, 9, "end"));
        }
    }

    private static XAttribute A(string key, object value) => new(key, value);
    private static XElement Line(double x1, double y1, double x2, double y2, string color) => new(Svg + "line", A("x1", x1), A("y1", y1), A("x2", x2), A("y2", y2), A("stroke", color));
    private static XElement Rect(double x, double y, double width, double height, string color) => new(Svg + "rect", A("x", x), A("y", y), A("width", width), A("height", height), A("fill", color));
    private static XElement TextAt(double x, double y, string text, int size, string anchor = "middle") => new(Svg + "text", A("x", x), A("y", y), A("font-size", size), A("text-anchor", anchor), A("fill", "#242424"), text);

    private sealed record Point(int X, double Mean, double Min, double Max);
    private sealed record Trace(string Name, string Color, Point[] Points, bool Dashed);
    private sealed record Panel(string Name, Trace[] Traces, (string Name, double Y)[] References);
}
