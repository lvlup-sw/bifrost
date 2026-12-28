// =============================================================================
// <copyright file="SoakCharts.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using static System.FormattableString;
using static Bifrost.Benchmarks.Subsystems.Concurrency.CampaignSvg;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

internal static class SoakCharts
{
    private const string Locking = "LockingPriority";
    private const string Relaxed = "MultiQueuePriority";
    private static readonly string[] Classes = ["Interactive", "Default", "Batch"];

    internal static void Write(string directory, TextWriter output)
    {
        var classes = new Dictionary<(string Binding, string Workers, string Class), Dictionary<string, string>>();
        foreach (var row in BenchmarkCsv.Rows(Path.Combine(directory, "soak-classes.csv"), true))
        {
            foreach (var field in new[] { "Offered", "Rejected", "Dispatched", "OfferedSharePct", "DispatchSharePct", "WaitP50Ms", "WaitP95Ms", "WaitP99Ms", "WaitMaxMs" }) _ = Parse(row[field]);
            classes[(row["Binding"], row["Workers"], row["Class"])] = row;
        }

        var runs = new Dictionary<(string, string), Dictionary<string, string>>();
        foreach (var row in BenchmarkCsv.Rows(Path.Combine(directory, "soak-runs.csv"), true))
        {
            foreach (var field in new[] { "MeanOccupancyPct", "InBandPct", "AllocBytesPerMinMean", "Gen0", "Gen1", "Gen2", "MaxBatchWaitSeconds", "DepthAdjustedBoundSeconds" }) _ = Parse(row[field]);
            runs[(row["Binding"], row["Workers"])] = row;
        }

        var wait = Open(920, 460, "Per-class p95 queue-wait — locking vs MultiQueue");
        wait.Add(Text(460, 26, "Per-class p95 queue-wait — locking vs MultiQueue", 16, weight: "bold"));
        wait.Add(Text(460, 45, "600 s consumer-shaped soak · lower is better · the exact min-key binding separates the classes the relaxed dequeue washes out", 11));
        Legend(wait, 320, 66, (Locking, Blue), (Relaxed, Orange));
        var fairness = Open(920, 460, "Dispatch fairness — offered share vs dispatch share");
        fairness.Add(Text(460, 26, "Dispatch fairness — offered share vs dispatch share by class", 16, weight: "bold"));
        fairness.Add(Text(460, 45, "The boost redistributes dispatch from Batch/Default toward Interactive — more sharply under the exact-ordering locking binding", 11));
        Legend(fairness, 210, 66, ("offered %", Gray), ("LockingPriority dispatch %", Blue), ("MultiQueuePriority dispatch %", Orange));
        foreach (var (workers, left) in new[] { ("2", 76), ("8", 520) })
        {
            var locked = ClassValues(classes, workers, Locking, "WaitP95Ms", 1000);
            var relaxed = ClassValues(classes, workers, Relaxed, "WaitP95Ms", 1000);
            Panel(wait, left, workers, Ceiling(Math.Max(locked.Max(), relaxed.Max())), "p95 wait (s)", "F1", (Blue, locked), (Orange, relaxed));
            Panel(
                fairness,
                left,
                workers,
                100,
                "share (%)",
                "F0",
                (Gray, ClassValues(classes, workers, Locking, "OfferedSharePct")),
                (Blue, ClassValues(classes, workers, Locking, "DispatchSharePct")),
                (Orange, ClassValues(classes, workers, Relaxed, "DispatchSharePct")));
        }

        var starvation = Starvation(runs);
        Save(directory, "chart-soak-queue-wait.svg", wait, output);
        Save(directory, "chart-soak-fairness.svg", fairness, output);
        Save(directory, "chart-soak-starvation.svg", starvation, output);
    }

    private static double[] ClassValues(
        Dictionary<(string Binding, string Workers, string Class), Dictionary<string, string>> classes,
        string workers,
        string binding,
        string field,
        double scale = 1) =>
        Classes.Select(c => Parse(classes[(binding, workers, c)][field]) / scale).ToArray();

    private static double Ceiling(double value)
    {
        if (value <= 0) return 1;
        double magnitude = Math.Pow(10, Math.Floor(Math.Log10(value)));
        return new[] { 1, 2, 2.5, 5, 10 }.Select(m => m * magnitude).First(m => value <= m);
    }

    private static void Panel(List<string> lines, int left, string workers, double maximum, string unit, string format, params (string Color, double[] Values)[] series)
    {
        double Y(double value) => 392 - (Math.Min(value, maximum) / maximum * 282);
        lines.Add(Text(left + 185, 98, workers + " workers", 13, fill: "#c9d1d9", weight: "bold"));
        for (int k = 0; k <= 5; k++)
        {
            double v = maximum * k / 5;
            Grid(lines, left, left + 370, Y(v));
            lines.Add(Text(left - 6, Y(v) + 4, Number(v, format), 10, "end"));
        }

        lines.Add(Text(left - 44, 251, unit, 10));
        double groupWidth = 370d / Classes.Length;
        double width = groupWidth * 0.74 / series.Length;
        for (int i = 0; i < Classes.Length; i++)
        {
            double x = left + (i * groupWidth);
            lines.Add(Text(x + (groupWidth / 2), 408, Classes[i], 11));
            for (int j = 0; j < series.Length; j++)
            {
                var (color, values) = series[j];
                double value = values[i], bar = x + (groupWidth * 0.13) + (j * width);
                lines.Add(Invariant($"<rect x=\"{bar:F1}\" y=\"{Y(value):F1}\" width=\"{width * 0.9:F1}\" height=\"{392 - Y(value):F1}\" rx=\"2\" fill=\"{color}\"/>"));
                lines.Add(Text(bar + (width * 0.45), Y(value) - 5, Number(value, format), 9, fill: color, weight: "bold"));
            }
        }
    }

    private static List<string> Starvation(Dictionary<(string Binding, string Workers), Dictionary<string, string>> runs)
    {
        var keys = new[] { (Locking, "2"), (Locking, "8"), (Relaxed, "2"), (Relaxed, "8") };
        double maximum = Ceiling(keys.Max(key => Math.Max(Parse(runs[key]["DepthAdjustedBoundSeconds"]), Parse(runs[key]["MaxBatchWaitSeconds"]))));
        double Y(double value) => 392 - (Math.Min(value, maximum) / maximum * 296);
        var lines = Open(760, 460, "Starvation bound — max batch wait vs depth-adjusted ceiling");
        lines.Add(Text(380, 26, "Starvation bound — max Batch wait vs the depth-adjusted ceiling", 15, weight: "bold"));
        lines.Add(Text(380, 45, "Each bar is the worst Batch wait observed; the tick is its depth-adjusted ceiling boostWindow + capacity·meanWork/workers", 11));
        Legend(lines, 230, 66, ("max Batch wait", Green), ("depth-adjusted bound", Red));
        for (int k = 0; k <= 5; k++)
        {
            double v = maximum * k / 5;
            Grid(lines, 80, 700, Y(v));
            lines.Add(Text(74, Y(v) + 4, Number(v, "F0"), 10, "end"));
        }

        Vertical(lines, 24, 244, "seconds");
        for (int i = 0; i < keys.Length; i++)
        {
            var row = runs[keys[i]];
            double center = 157.5 + (155 * i), bar = center - 38.75;
            double wait = Parse(row["MaxBatchWaitSeconds"]), bound = Parse(row["DepthAdjustedBoundSeconds"]);
            bool held = string.Equals(row["StarvationBoundHeld"].Trim(), "true", StringComparison.OrdinalIgnoreCase);
            lines.Add(Invariant($"<rect x=\"{bar:F1}\" y=\"{Y(wait):F1}\" width=\"77.5\" height=\"{392 - Y(wait):F1}\" rx=\"3\" fill=\"{Green}\"/>"));
            lines.Add(Text(center, Y(wait) - 6, Number(wait, "F0") + "s", 10, fill: Green, weight: "bold"));
            lines.Add(Invariant($"<line x1=\"{bar - 6:F1}\" y1=\"{Y(bound):F1}\" x2=\"{bar + 83.5:F1}\" y2=\"{Y(bound):F1}\" stroke=\"{Red}\" stroke-width=\"2.5\"/>"));
            lines.Add(Text(center, Y(bound) - 6, Number(bound, "F0") + "s", 10, fill: Red));
            lines.Add(Text(center, 410, keys[i].Item1 == Locking ? "Lock" : "MQ", 11));
            lines.Add(Text(center, 424, keys[i].Item2 + "w", 11));
            lines.Add(Text(center, 438, held ? "HELD" : "EXCEEDED", 10, fill: held ? Green : Red, weight: "bold"));
        }

        return lines;
    }
}
