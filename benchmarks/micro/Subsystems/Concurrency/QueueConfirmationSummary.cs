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
            var process = ProcessFile().Match(Path.GetFileNameWithoutExtension(file));
            if (!process.Success)
            {
                continue;
            }

            foreach (var line in File.ReadLines(file))
            {
                var fields = new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (Match field in Field().Matches(line))
                {
                    fields[field.Groups[1].Value] = field.Groups[2].Value;
                }

                var paired = fields.ContainsKey("pairMedianNs");
                if (!paired && !fields.ContainsKey("Mops"))
                {
                    continue;
                }

                string[] labels = ["payload", "custom", "population", "c", "threads"];
                var scenario = process.Groups[1].Value + "," + string.Join(",", labels.Select(label => fields.GetValueOrDefault(label, "")));
                var variant = process.Groups[2].Value;
                foreach (var metric in paired ? new[] { "pairMedianNs", "stripeMedianNs" } : ["Mops"])
                {
                    if (!groups.TryGetValue(scenario + "," + metric, out var variants))
                    {
                        groups.Add(scenario + "," + metric, variants = new(StringComparer.Ordinal));
                    }

                    if (!variants.TryGetValue(variant, out var values))
                    {
                        variants.Add(variant, values = []);
                    }

                    values.Add(double.Parse(fields[metric], CultureInfo.InvariantCulture));
                }
            }
        }

        var content = new MemoryStream();
        using (content)
        using (var writer = new Utf8JsonWriter(content, new JsonWriterOptions { Indented = true }))
        {
            writer.WriteStartObject();
            foreach (var (scenario, variants) in groups)
            {
                writer.WriteStartObject(scenario);
                report.Write(scenario);
                foreach (var (variant, values) in variants)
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

                report.Write('\n');
                writer.WriteEndObject();
            }

            writer.WriteEndObject();
            writer.Flush();
            File.WriteAllBytes(Path.Combine(directory, "summary.json"), content.ToArray());
        }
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
