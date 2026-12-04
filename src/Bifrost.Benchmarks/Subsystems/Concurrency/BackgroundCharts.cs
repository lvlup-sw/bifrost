// =============================================================================
// <copyright file="BackgroundCharts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using static System.FormattableString;

namespace Strategos.Benchmarks.Subsystems.Concurrency;

/// <summary>Regenerates the three concurrency background figures from the original published measurements.</summary>
internal static class BackgroundCharts
{
    private const string Gray = "#8b949e";
    private const string Blue = "#58a6ff";
    private const string Orange = "#f0883e";

    internal static void Write(string directory, TextWriter output)
    {
        foreach (var (name, lines) in new[]
        {
            ("chart-throughput-contended.svg", Throughput()),
            ("chart-soak-interactive-p95.svg", Soak()),
            ("chart-dr7-fifo-gate.svg", Fifo()),
        })
        {
            var path = Path.Combine(Path.GetFullPath(directory), name);
            File.WriteAllText(path, string.Join('\n', lines) + "\n</svg>\n");
            output.WriteLine($"wrote {path}");
        }
    }

    private static List<string> Header(int height, string title, string heading, string source) =>
    [
        $"<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 720 {height}\" font-family=\"ui-sans-serif, system-ui, sans-serif\" role=\"img\" aria-label=\"{title}\">",
        Text(360, 24, heading, 15, weight: "bold"),
        Text(360, 42, source, 11),
    ];

    private static string Text(double x, double y, string value, int size, string anchor = "middle", string fill = Gray, string weight = "normal") =>
        Invariant($"<text x=\"{x:F1}\" y=\"{y:F1}\" font-size=\"{size}\" text-anchor=\"{anchor}\" fill=\"{fill}\" font-weight=\"{weight}\">{value}</text>");

    private static void Axis(List<string> lines, int maximum, int step, string unit, Func<double, double> yFor)
    {
        for (int tick = 0; tick <= maximum; tick += step)
        {
            double y = yFor(tick);
            lines.Add(Invariant($"<line x1=\"70\" y1=\"{y:F1}\" x2=\"690\" y2=\"{y:F1}\" stroke=\"{Gray}\" stroke-opacity=\"0.25\" stroke-width=\"1\"/>"));
            lines.Add(Text(62, y + 4, Invariant($"{tick}{unit}"), 11, "end"));
        }
    }

    private static void Legend(List<string> lines, params (string Name, string Color)[] entries)
    {
        int y = 72;
        foreach (var (name, color) in entries)
        {
            lines.Add(Invariant($"<rect x=\"84\" y=\"{y - 9}\" width=\"12\" height=\"12\" rx=\"2\" fill=\"{color}\"/>"));
            lines.Add(Text(102, y + 1, name, 12, "start"));
            y += 20;
        }
    }

    private static List<string> Throughput()
    {
        int[] threads = [1, 4, 16, 32, 64];
        double[] relaxed = [15.4, 35.4, 76.7, 82.2, 80.2];
        double[] locking = [22.2, 18.8, 17.4, 17.5, 12.7];
        var lines = Header(420, "Contended throughput: MultiQueue vs locking baseline",
            "Contended throughput — UniformMixed5050 (i9-13900K, 0.5 s windows)",
            "Bifrost port numbers · docs/benchmarks/2026-06-cpq-port-parity.md §3");
        static double Y(double value) => 356 - (value / 90 * 300);
        double X(int index) => 70 + (index * 620d / (threads.Length - 1));
        Axis(lines, 90, 15, string.Empty, Y);
        lines.Add(Text(24, 206, "M ops/s", 12));
        for (int i = 0; i < threads.Length; i++)
        {
            lines.Add(Text(X(i), 374, Invariant($"{threads[i]}"), 11));
        }

        lines.Add(Text(380, 394, "threads", 12));
        foreach (var (series, color, offset) in new[] { (relaxed, Orange, -10), (locking, Blue, 18) })
        {
            var points = string.Join(' ', series.Select((v, i) => Invariant($"{X(i):F1},{Y(v):F1}")));
            lines.Add($"<polyline points=\"{points}\" fill=\"none\" stroke=\"{color}\" stroke-width=\"2.5\"/>");
            for (int i = 0; i < series.Length; i++)
            {
                double x = X(i), y = Y(series[i]);
                lines.Add(Invariant($"<circle cx=\"{x:F1}\" cy=\"{y:F1}\" r=\"4\" fill=\"{color}\"/>"));
                lines.Add(Text(x, y + offset, Invariant($"{series[i]:G}"), 10, fill: color));
            }
        }

        Legend(lines, ("ConcurrentPriorityQueue (relaxed two-choice)", Orange), ("LockingPriorityQueue (exact, global lock)", Blue));
        return lines;
    }

    private static List<string> Soak()
    {
        var lines = Header(400, "Soak: interactive p95 queue wait by binding",
            "Interactive-class p95 queue wait — consumer-shaped soak (600 s release)",
            "Lower is better · docs/benchmarks/2026-06-cpq-soak.md");
        static double Y(double value) => 330 - (value / 100 * 274);
        Axis(lines, 100, 20, "s", Y);
        foreach (var (center, label, locking, relaxed) in new[] { (225, "2 workers", 33.375, 93.318), (535, "8 workers", 1.003, 15.417) })
        {
            Bar(lines, center - 96, Y(locking), 90, Blue, Invariant($"{locking:F1}s"), 12, "bold");
            Bar(lines, center + 6, Y(relaxed), 90, Orange, Invariant($"{relaxed:F1}s"), 12, "bold");
            lines.Add(Text(center, 352, label, 13));
        }

        Legend(lines, ("LockingPriorityWorkQueue", Blue), ("ConcurrentPriorityWorkQueue", Orange));
        lines.Add(Text(360, 388, "Seconds-long work items, capacity 128 — the low-contention regime where exact ordering wins", 11));
        return lines;
    }

    private static List<string> Fifo()
    {
        var lines = Header(400, "DR-7 FIFO gate: baseline vs rewrite vs fix",
            "DR-7 FIFO no-regression gate — 10k-item round trip (ShortRun means)",
            "Lower is better · docs/benchmarks/2026-06-cpq-orchestrator-baseline.md");
        static double Y(double value) => 330 - (value / 22 * 274);
        Axis(lines, 22, 4, "ms", Y);
        (string Label, double Baseline, double Rewrite, double Fixed)[] groups =
            [("1 worker", 2.109, 4.549, 2.956), ("2 workers", 3.130, 5.961, 3.135), ("8 workers", 10.342, 19.632, 12.275)];
        const string red = "#f85149", green = "#3fb950";
        for (int i = 0; i < groups.Length; i++)
        {
            var group = groups[i];
            double center = 70 + (620d / groups.Length * (i + 0.5));
            Bar(lines, center - 86, Y(group.Baseline), 52, Gray, Invariant($"{group.Baseline:F2}"), 10);
            Bar(lines, center - 26, Y(group.Rewrite), 52, red, Invariant($"{group.Rewrite:F2}"), 10);
            Bar(lines, center + 34, Y(group.Fixed), 52, green, Invariant($"{group.Fixed:F2}"), 10);
            lines.Add(Text(center, 352, group.Label, 13));
        }

        Legend(lines, ("Baseline before port (T1)", Gray), ("After IWorkQueue rewrite (T28) — gate FAIL", red), ("After T28-fix remediation — gate PASS", green));
        lines.Add(Text(360, 388, "T28-fix also restored the deterministic 0 B/op allocation profile at 1 worker (0 B in both runs)", 11));
        return lines;
    }

    private static void Bar(List<string> lines, double x, double y, int width, string color, string label, int size, string weight = "normal")
    {
        lines.Add(Invariant($"<rect x=\"{x:F1}\" y=\"{y:F1}\" width=\"{width}\" height=\"{330 - y:F1}\" rx=\"3\" fill=\"{color}\"/>"));
        lines.Add(Text(x + (width / 2d), y - 8, label, size, fill: color, weight: weight));
    }
}
