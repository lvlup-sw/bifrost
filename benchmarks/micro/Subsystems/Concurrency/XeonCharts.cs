// =============================================================================
// <copyright file="XeonCharts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using static System.FormattableString;
using static Bifrost.Benchmarks.Subsystems.Concurrency.CampaignSvg;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

/// <summary>The June D64s_v6 charts share fixed axes and legends. Their data layers are recomputed from the selected campaign.</summary>
internal sealed class XeonCharts
{
    private const string Relaxed = "MultiQueueRelaxed";
    private const string Locked = "LockingBaseline";
    private const string MultiPair = "MultiQueue_EnqueueDequeue_Int";
    private static readonly int[] Threads = [1, 2, 4, 8, 16, 32, 64];
    private static readonly int[] Pops = [10, 1000, 100000, 1000000];
    private static readonly int[] Sticky = [1, 2, 4, 8];
    private static readonly string[] Workloads = ["UniformMixed5050", "SplitProducerConsumer", "NarrowKeyRange", "Drain"];
    private static readonly string[] Colors = [Orange, "#39c5cf", "#bc8cff", Green];
    private readonly string directory;
    private readonly Dictionary<(string Target, string Workload, int Threads), double> rates = [];
    private readonly Dictionary<(string Target, string Workload, int Threads), double> arity = [];
    private readonly Dictionary<(string Workload, int Threads, int Capacity), double> buffer = [];
    private readonly Dictionary<(string Workload, int Threads, int Stickiness), double> stickiness = [];
    private readonly Dictionary<(string Method, int Population), double> latency = [];
    private readonly Dictionary<(string Method, int Population), double> before = [];
    private readonly Dictionary<(string Element, int Capacity, int Population), double> bufferLatency = [];

    internal XeonCharts(string directory)
    {
        this.directory = directory;
        foreach (var (path, target) in new[] { ("throughput.csv", rates), ("ab/arity8/throughput.csv", arity) })
        {
            foreach (var row in Rows(path)) target[(row["Target"], row["Workload"], Integer(row["ThreadCount"]))] = Parse(row["OpsPerSecond"]) / 1e6;
        }

        foreach (var row in Rows("throughput-stickiness.csv").Where(r => r["Target"] == Relaxed))
        {
            stickiness[(row["Workload"], Integer(row["ThreadCount"]), Integer(row["Stickiness"]))] = Parse(row["OpsPerSecond"]) / 1e6;
        }

        foreach (var row in Rows("ab/buffered/throughput-buffered-ab.csv"))
        {
            buffer[(row["Workload"], Integer(row["ThreadCount"]), Integer(row["BufferCapacity"]))] = Parse(row["OpsPerSecond"]) / 1e6;
        }

        foreach (var (path, target) in new[] { ("cpq-singlethreaded-latency-report.csv", latency), ("ab/bitmask-before/latency-report.csv", before) })
        {
            foreach (var row in Rows(path).Where(r => r["Method"].EndsWith("_Int", StringComparison.Ordinal))) target[(row["Method"], Integer(row["Population"]))] = Mean(row);
        }

        foreach (var row in Rows("ab/buffered/buffered-latency-report.csv"))
        {
            string? element = GetBufferedElementKind(row["Method"]);
            if (element is not null)
            {
                bufferLatency[(element, Integer(row["BufferCapacity"]), Integer(row["Population"]))] = Mean(row);
            }
        }
    }

    internal void Write(TextWriter output)
    {
        string[] charts = ["scalability", "speedup", "latency", "relaxation-cost", "near-linear", "stickiness", "stickiness-lowthread", "bitmask-latency", "buffering-throughput", "buffering-latency", "arity-throughput"];
        var rendered = new List<(string File, string Body)>();
        foreach (string chart in charts)
        {
            string file = $"chart-xeon-{chart}.svg";
            rendered.Add((file, RenderChartTemplate(chart, file)));
        }

        foreach (var (file, body) in rendered)
        {
            File.WriteAllText(Path.Combine(directory, file), body);
            output.WriteLine($"wrote {file}");
        }
    }

    private static string? GetBufferedElementKind(string method)
    {
        if (method.Contains("ReferenceElement", StringComparison.Ordinal))
        {
            return "Reference";
        }

        return method.Contains("ValueElement", StringComparison.Ordinal) ? "Value" : null;
    }

    private string RenderChartTemplate(string chart, string file)
    {
        using var stream = typeof(XeonCharts).Assembly.GetManifestResourceStream($"XeonCharts.{file}") ?? throw new InvalidDataException(file);
        using var reader = new StreamReader(stream);
        var lines = new List<string>();
        int panel = 0;
        while (reader.ReadLine() is { } line)
        {
            if (line == "<!-- measurements -->")
            {
                Render(lines, chart, panel++);
            }
            else
            {
                lines.Add(line);
            }
        }

        return string.Join('\n', lines) + "\n";
    }

    private static int Integer(string s) => int.Parse(s, System.Globalization.CultureInfo.InvariantCulture);

    private static double Mean(Dictionary<string, string> row) => Parse(row["Mean"].Replace(" ns", string.Empty, StringComparison.Ordinal).Replace(",", string.Empty, StringComparison.Ordinal));

    private IEnumerable<Dictionary<string, string>> Rows(string path) => BenchmarkCsv.Rows(Path.Combine(directory, path), true);

    private static void Series(List<string> lines, int[] keys, Func<int, double?> read, Func<int, double> x, Func<double, double> y, string color,
        string radius, string dash = "", string width = "2.5", string opacity = "", int labelOffset = 0)
    {
        var values = keys.Select((key, index) => (X: x(index), V: read(key))).Where(p => p.V.HasValue).Select(p => (p.X, V: p.V!.Value)).ToArray();
        string pts = string.Join(' ', values.Select(p => Invariant($"{p.X:F1},{y(p.V):F1}")));
        string style = dash.Length == 0 ? string.Empty : $" stroke-dasharray=\"{dash}\"";
        lines.Add($"<polyline points=\"{pts}\" fill=\"none\" stroke=\"{color}\" stroke-width=\"{width}\"{style}{opacity}/>");
        foreach (var (px, value) in values)
        {
            lines.Add(Invariant($"<circle cx=\"{px:F1}\" cy=\"{y(value):F1}\" r=\"{radius}\" fill=\"{color}\"{opacity}/>"));
            if (labelOffset != 0) lines.Add(Text(px, y(value) + labelOffset, Number(value, "F0"), 9, fill: color));
        }
    }

    private void Render(List<string> lines, string chart, int index)
    {
        string wl = Workloads[index];
        if (chart is "scalability" or "buffering-throughput" or "arity-throughput")
        {
            Throughput(lines, chart, index);
        }
        else if (chart is "bitmask-latency" or "buffering-latency" or "latency")
        {
            LatencyPanel(lines, chart, index);
        }
        else if (chart == "stickiness-lowthread")
        {
            LowThread(lines, index);
        }
        else if (chart == "speedup")
        {
            Speedup(lines);
        }
        else if (chart == "near-linear")
        {
            NearLinear(lines, wl);
        }
        else if (chart == "stickiness")
        {
            Stickiness(lines);
        }
        else
        {
            Rank(lines);
        }
    }

    private void NearLinear(List<string> lines, string wl)
    {
        for (int i = 0; i < Threads.Length - 1; i++)
        {
            int a = Threads[i], b = Threads[i + 1];
            double ratio = Divide(rates[(Relaxed, wl, b)], rates[(Relaxed, wl, a)]);
            double x = 74 + ((i + 0.5) * 656 / 6), width = 656d / 6 * 0.62, y = 372 - (ratio / 2.2 * 300);
            string color = ratio < 1 ? Red : Orange;
            lines.Add(Invariant($"<rect x=\"{x - (width / 2):F1}\" y=\"{y:F1}\" width=\"{width:F1}\" height=\"{372 - y:F1}\" rx=\"3\" fill=\"{color}\"/>"));
            lines.Add(Text(x, y - 7, Number(ratio, "F2") + "×", 11, fill: color, weight: "bold"));
            lines.Add(Text(x, 390, Invariant($"{a}–{b}"), 10));
        }
    }

    private void Stickiness(List<string> lines)
    {
        for (int i = 0; i < Workloads.Length; i++)
        {
            string workload = Workloads[i];
            Series(lines, Sticky, s => stickiness[(workload, 2, s)], j => 74 + (j * 656d / 3), v => 372 - (v / 24 * 302), Colors[i], "3.5");
        }
    }

    private static double Divide(double numerator, double denominator) => denominator == 0 ? throw new InvalidDataException("A rate denominator is zero.") : numerator / denominator;

    private static double? Get<TKey>(Dictionary<TKey, double> values, TKey key) where TKey : notnull => values.TryGetValue(key, out var value) ? value : null;

    private void Throughput(List<string> lines, string chart, int index)
    {
        bool compareArity = chart == "arity-throughput";
        string wl = Workloads[compareArity && index == 1 ? 2 : index];
        int left = 70 + (440 * (index % 2)), top = 110 + (300 * (index / 2)), bottom = top + (compareArity ? 250 : 230);
        double maximum = compareArity ? 130 : 120;
        double X(int i) => left + (i * 360d / 6);
        double Y(double value) => bottom - (Math.Min(value, maximum) / maximum * (bottom - top));
        double? Hero(int t) => chart switch
        {
            "arity-throughput" => arity[(Relaxed, wl, t)],
            "buffering-throughput" => Get(buffer, (wl, t, 16)),
            _ => Get(rates, (Relaxed, wl, t)),
        };
        Series(lines, Threads, Hero, X, Y, Orange, "3");
        if (compareArity)
        {
            Series(lines, Threads, t => rates[(Relaxed, wl, t)], X, Y, Gray, "3");
        }
        else if (chart == "buffering-throughput")
        {
            Series(lines, Threads, t => Get(buffer, (wl, t, 0)), X, Y, Gray, "3");
        }
        else
        {
            Series(lines, Threads, t => Get(rates, (Locked, wl, t)), X, Y, Blue, "3");
            Series(lines, Threads, t => Get(rates, ("MultiQueueDequeueMin", wl, t)), X, Y, Gray, "3");
        }

        var peak = Threads.Select((t, i) => (Value: Hero(t) ?? throw new InvalidDataException($"Missing {wl} thread count {t}"), Index: i)).MaxBy(p => p.Value);
        lines.Add(Text(X(peak.Index), Y(peak.Value) - 8, Number(peak.Value, "F0"), 10, fill: Orange, weight: "bold"));
    }

    private void Speedup(List<string> lines)
    {
        static double Y(double v) => 388 - ((Math.Log2(Math.Clamp(v, 0.25, 32)) + 2) / 7 * 302);
        double Value(string workload, int t) => Divide(rates[(Relaxed, workload, t)], rates[(Locked, workload, t)]);
        for (int i = 0; i < Workloads.Length; i++)
            Series(lines, Threads, t => Value(Workloads[i], t), j => 76 + (j * 624d / 6), Y, Colors[i], "3.5");
        double previous = -1e9;
        foreach (int i in Enumerable.Range(0, Workloads.Length).OrderByDescending(i => Value(Workloads[i], 64)))
        {
            double v = Value(Workloads[i], 64);
            previous = Math.Max(Y(v), previous + 15);
            lines.Add(Text(710, previous + 3, Number(v, "F0") + "×", 11, "start", Colors[i], "bold"));
        }
    }

    private void LatencyPanel(List<string> lines, string chart, int index)
    {
        if (chart == "latency")
        {
            UnbufferedLatency(lines);
            return;
        }

        bool bitmask = chart == "bitmask-latency";
        int left = bitmask || index == 0 ? 86 : 520;
        int span = bitmask ? 644 : 360, maximum = bitmask ? 280 : 200, top = bitmask ? 96 : 112;
        string element = index == 0 ? "Value" : "Reference";
        double X(int i) => left + (i * (double)span / 3);
        double Y(double value) => 392 - (Math.Min(value, maximum) / maximum * (392 - top));
        foreach (var (capacity, color, dash) in new[] { (0, Gray, "5 4"), (16, Orange, "") })
        {
            Series(lines, Pops, p => LookupComparisonLatency(bitmask, element, capacity, p), X, Y, color, "3", dash, labelOffset: -8);
        }
    }

    private void UnbufferedLatency(List<string> lines)
    {
        int[] pops = Pops[1..];
        foreach (var (method, color) in new[] { (MultiPair, Orange), ("Locking_EnqueueDequeue_Int", Blue), ("RawLocked_EnqueueDequeue_Int", Gray) })
        {
            Series(lines, pops, p => latency[(method, p)], i => 76 + (i * 654d / 2), v => 372 - (Math.Min(v, 200) / 200 * 302), color, "3.5", labelOffset: -9);
        }
    }

    private double? LookupComparisonLatency(bool bitmask, string element, int capacity, int population)
    {
        if (!bitmask)
        {
            return Get(bufferLatency, (element, capacity, population));
        }

        var source = capacity == 0 ? before : latency;
        return Get(source, (MultiPair, population));
    }

    private void LowThread(List<string> lines, int index)
    {
        var wl = Workloads[index];
        int left = 70 + (440 * (index % 2)), right = left + 360, top = 110 + (300 * (index / 2)), bottom = top + 230;
        double X(int i) => left + (i * 360d / 3);
        double Y(double v) => bottom - (Math.Min(v, 24) / 24 * 230);
        double naive1 = rates[(Locked, wl, 1)], naive2 = rates[(Locked, wl, 2)];
        lines.Add(Invariant($"<line x1=\"{left}\" y1=\"{Y(naive2):F1}\" x2=\"{right}\" y2=\"{Y(naive2):F1}\" stroke=\"{Blue}\" stroke-width=\"1.8\" stroke-dasharray=\"6 4\"/>"));
        lines.Add(Text(right - 4, Y(naive2) - 5, "Naive 2T", 10, "end", Blue));
        if (naive1 <= 24)
        {
            lines.Add(Invariant($"<line x1=\"{left}\" y1=\"{Y(naive1):F1}\" x2=\"{right}\" y2=\"{Y(naive1):F1}\" stroke=\"{Blue}\" stroke-opacity=\"0.5\" stroke-width=\"1.4\" stroke-dasharray=\"2 3\"/>"));
            lines.Add(Text(right - 4, Y(naive1) - 5, "Naive 1T", 10, "end", Blue));
        }
        else
        {
            lines.Add(Text(right - 4, top + 12, Invariant($"Naive 1T = {naive1:F0} (above)"), 10, "end", Blue));
        }

        Series(lines, Sticky, s => stickiness[(wl, 1, s)], X, Y, Orange, "2.5", "5 4", "2", " opacity=\"0.75\"");
        Series(lines, Sticky, s => stickiness[(wl, 2, s)], X, Y, Orange, "3");
    }

    private static void Rank(List<string> lines)
    {
        int[] cores = [4, 8, 16, 32, 64, 128];
        static double X(int i) => 80 + (i * 650d / 5);
        static double Value(double core)
        {
            var n = 4 * core;
            return (5d / 6 * n) - 1 + (1 / (6 * n));
        }

        static double Y(double c) => 372 - (Value(c) / 460 * 302);
        string points = string.Join(' ', cores.Select((c, i) => Invariant($"{X(i):F1},{Y(c):F1}")));
        lines.Add($"<polyline points=\"{points}\" fill=\"none\" stroke=\"{Orange}\" stroke-width=\"2.5\"/>");
        for (int i = 0; i < cores.Length; i++)
        {
            int c = cores[i];
            bool host = c == 64;
            string color = host ? Red : Orange;
            lines.Add(Invariant($"<circle cx=\"{X(i):F1}\" cy=\"{Y(c):F1}\" r=\"{(host ? "5" : "3.5")}\" fill=\"{color}\"/>"));
            lines.Add(Text(X(i), Y(c) - 9, Number(Value(c), "F0"), 10, fill: color, weight: host ? "bold" : "normal"));
        }

        lines.Add(Text(X(4), Y(64) + 22, "D64s_v6 (n=256)", 11, fill: Red, weight: "bold"));
    }
}
