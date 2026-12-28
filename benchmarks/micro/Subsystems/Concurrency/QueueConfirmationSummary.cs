// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

internal static partial class QueueConfirmationSummary
{
    [GeneratedRegex(@"\A(batch-sparse|buffered-single|perf|batch)-[0-9]+-[0-9]+-(.+)\z", RegexOptions.CultureInvariant)]
    private static partial Regex ProcessFile();

    [GeneratedRegex(@"(\w+)=([^ ]+)", RegexOptions.CultureInvariant)]
    private static partial Regex Field();

    internal static void Write(string directory, TextWriter report)
    {
        var groups = new Dictionary<string, Dictionary<string, List<double>>>(StringComparer.Ordinal);
        foreach (var file in Directory.EnumerateFiles(directory, "*.txt").Order(StringComparer.Ordinal))
        {
            CollectProcessFile(file, groups);
        }

        using var content = new MemoryStream();
        using var writer = new Utf8JsonWriter(content, new JsonWriterOptions { Indented = true });
        writer.WriteStartObject();
        foreach (var (scenario, variants) in groups)
        {
            WriteScenarioVariants(writer, report, scenario, variants);
        }

        writer.WriteEndObject();
        writer.Flush();
        File.WriteAllBytes(Path.Combine(directory, "summary.json"), content.ToArray());
    }

    private static void CollectProcessFile(string file, Dictionary<string, Dictionary<string, List<double>>> groups)
    {
        var process = ProcessFile().Match(Path.GetFileNameWithoutExtension(file));
        if (!process.Success)
        {
            return;
        }

        var mode = process.Groups[1].Value;
        var variant = process.Groups[2].Value;
        foreach (var line in File.ReadLines(file))
        {
            RecordProcessLine(line, mode, variant, groups);
        }
    }

    private static void RecordProcessLine(
        string line,
        string mode,
        string variant,
        Dictionary<string, Dictionary<string, List<double>>> groups)
    {
        var fields = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (Match field in Field().Matches(line))
        {
            fields[field.Groups[1].Value] = field.Groups[2].Value;
        }

        var paired = fields.ContainsKey("pairMedianNs");
        if (!paired && !fields.ContainsKey("Mops"))
        {
            return;
        }

        var scenario = BuildScenarioKey(mode, fields);
        foreach (var metric in paired ? new[] { "pairMedianNs", "stripeMedianNs" } : ["Mops"])
        {
            RecordMetricSample(groups, scenario + "," + metric, variant, double.Parse(fields[metric], CultureInfo.InvariantCulture));
        }
    }

    private static string BuildScenarioKey(string mode, Dictionary<string, string> fields)
    {
        string[] labels = ["payload", "custom", "population", "c", "threads"];
        var parts = new string[labels.Length + 1];
        parts[0] = mode;
        for (int i = 0; i < labels.Length; i++)
        {
            parts[i + 1] = fields.GetValueOrDefault(labels[i], string.Empty);
        }

        return string.Join(",", parts);
    }

    private static void RecordMetricSample(
        Dictionary<string, Dictionary<string, List<double>>> groups,
        string groupKey,
        string variant,
        double sample)
    {
        if (!groups.TryGetValue(groupKey, out var variants))
        {
            groups.Add(groupKey, variants = new(StringComparer.Ordinal));
        }

        if (!variants.TryGetValue(variant, out var values))
        {
            variants.Add(variant, values = []);
        }

        values.Add(sample);
    }

    private static void WriteScenarioVariants(
        Utf8JsonWriter writer,
        TextWriter report,
        string scenario,
        Dictionary<string, List<double>> variants)
    {
        writer.WriteStartObject(scenario);
        report.Write(scenario);
        foreach (var (variant, values) in variants)
        {
            WriteVariantStats(writer, report, variant, values);
        }

        report.Write('\n');
        writer.WriteEndObject();
    }

    private static void WriteVariantStats(Utf8JsonWriter writer, TextWriter report, string variant, List<double> values)
    {
        var median = PairedQueueSummary.Median([..values]);
        var min = values.Min();
        var max = values.Max();
        writer.WriteStartObject(variant);
        writer.WriteNumber("n", values.Count);
        WriteNumber(writer, "median", median);
        WriteNumber(writer, "min", min);
        WriteNumber(writer, "max", max);
        writer.WriteStartArray("values");
        foreach (var value in values)
        {
            WriteNumber(writer, null, value);
        }

        writer.WriteEndArray();
        writer.WriteEndObject();
        report.Write(FormattableString.Invariant($" {variant}={median:F3} [{min:F3},{max:F3}] n={values.Count}"));
    }

    // WriteRawValue does not indent array elements; retain the archived JSON layout.
    internal static void WriteNumber(Utf8JsonWriter writer, string? key, double value)
    {
        if (key is not null)
        {
            writer.WritePropertyName(key);
        }

        var indent = key is null ? "\n" + new string(' ', writer.CurrentDepth * 2) : "";
        writer.WriteRawValue(indent + Number(value));
    }

    internal static string Number(double value)
    {
        var text = value.ToString("R", CultureInfo.InvariantCulture).ToLowerInvariant();
        if (Math.Abs(value) >= 1e16 && !text.Contains('e'))
        {
            var digits = text.TrimStart('-');
            var significant = digits.TrimEnd('0');
            var mantissa = significant.Length == 1 ? significant : significant.Insert(1, ".");
            text = (double.IsNegative(value) ? "-" : "") + mantissa + "e+" + (digits.Length - 1).ToString(CultureInfo.InvariantCulture);
        }
        else if (!text.Contains('.') && !text.Contains('e'))
        {
            text += ".0";
        }

        return text;
    }
}
