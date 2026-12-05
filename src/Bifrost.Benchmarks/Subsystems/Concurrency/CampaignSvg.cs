// =============================================================================
// <copyright file="CampaignSvg.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using static System.FormattableString;

namespace Strategos.Benchmarks.Subsystems.Concurrency;

internal static class CampaignSvg
{
    internal const string Gray = "#8b949e";
    internal const string Blue = "#58a6ff";
    internal const string Orange = "#f0883e";
    internal const string Red = "#f85149";
    internal const string Green = "#3fb950";
    internal static string Number(double value, string format) => value.ToString(format, CultureInfo.InvariantCulture);
    internal static double Parse(string value) => double.Parse(value, CultureInfo.InvariantCulture);
    internal static string Label(string text) => text.Replace("&", "&amp;", StringComparison.Ordinal).Replace("<", "&lt;", StringComparison.Ordinal).Replace(">", "&gt;", StringComparison.Ordinal);
    internal static List<string> Open(int width, int height, string title) =>
        [Invariant($"<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 {width} {height}\" font-family=\"ui-sans-serif, system-ui, sans-serif\" role=\"img\" aria-label=\"{Label(title)}\">")];
    internal static string Text(double x, double y, string label, int size = 12, string anchor = "middle", string fill = Gray, string weight = "normal") =>
        Invariant($"<text x=\"{x:F1}\" y=\"{y:F1}\" font-size=\"{size}\" text-anchor=\"{anchor}\" fill=\"{fill}\" font-weight=\"{weight}\">{Label(label)}</text>");
    internal static void Vertical(List<string> lines, double x, double y, string label) =>
        lines.Add(Invariant($"<text x=\"{x:F1}\" y=\"{y:F1}\" font-size=\"12\" text-anchor=\"middle\" fill=\"{Gray}\" transform=\"rotate(-90 {x:F1} {y:F1})\">{Label(label)}</text>"));
    internal static void Legend(List<string> lines, int x, int y, params (string Label, string Color)[] entries)
    {
        double current = x;
        foreach (var (label, color) in entries)
        {
            string coord = Number(current, "R");
            if (current != x && !coord.Contains('.')) coord += ".0";
            lines.Add(Invariant($"<rect x=\"{coord}\" y=\"{y - 9}\" width=\"12\" height=\"12\" rx=\"2\" fill=\"{color}\"/>"));
            lines.Add(Text(current + 18, y + 1, label, anchor: "start"));
            current += 26 + (label.Length * 7.2);
        }
    }

    internal static void Grid(List<string> lines, int left, int right, double y) =>
        lines.Add(Invariant($"<line x1=\"{left}\" y1=\"{y:F1}\" x2=\"{right}\" y2=\"{y:F1}\" stroke=\"{Gray}\" stroke-opacity=\"0.2\" stroke-width=\"1\"/>"));

    internal static void Save(string directory, string name, List<string> lines, TextWriter output)
    {
        File.WriteAllText(Path.Combine(directory, name), string.Join('\n', lines) + "\n</svg>\n");
        output.WriteLine($"wrote {name}");
    }
}
