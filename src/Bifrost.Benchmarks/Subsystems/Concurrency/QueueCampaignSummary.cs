// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Globalization;
using System.Numerics;
using System.Text.Json;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

internal static class QueueCampaignSummary
{
    internal static void Write(string directory, TextWriter report, bool targeted)
    {
        string[] modes = targeted ? ["perf", "batch", "batch-sparse", "dense"] : ["perf", "batch"];
        var prefix = targeted ? "final" : "retained";
        using var content = new MemoryStream();
        using var writer = new Utf8JsonWriter(content, new JsonWriterOptions { Indented = true });
        writer.WriteStartObject();
        foreach (var mode in modes)
        {
            writer.WriteStartObject(mode);
            report.WriteLine(mode);
            var groups = new Dictionary<string, Dictionary<string, List<double>>>(StringComparer.Ordinal);
            var batch = mode.StartsWith("batch", StringComparison.Ordinal);
            string[] labels = batch ? ["payload", "custom", "population", "c"] : ["population", "c", "threads"];
            var stem = $"{prefix}-{mode}-";
            foreach (var file in Directory.EnumerateFiles(directory, stem + "*.txt").Order(StringComparer.Ordinal))
            {
                var parts = Path.GetFileNameWithoutExtension(file)[stem.Length..].Split('-');
                if (parts.Length < 3 || parts[0].Length != 1 || parts[1].Length != 1 ||
                    !char.IsAsciiDigit(parts[0][0]) || !char.IsAsciiDigit(parts[1][0]))
                {
                    continue;
                }

                foreach (var line in File.ReadLines(file))
                {
                    var fields = new Dictionary<string, string>(StringComparer.Ordinal);
                    foreach (var token in line.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries).Skip(1))
                    {
                        var separator = token.IndexOf('=');
                        if (separator < 0)
                        {
                            throw new InvalidDataException($"Invalid measurement field {token}.");
                        }

                        fields[token[..separator]] = token[(separator + 1)..];
                    }

                    var key = string.Join(" ", labels.Select(label => label + "=" + fields[label]));
                    if (!groups.TryGetValue(key, out var versions))
                    {
                        groups.Add(key, versions = new(StringComparer.Ordinal));
                    }

                    if (!versions.TryGetValue(parts[^1], out var values))
                    {
                        versions.Add(parts[^1], values = []);
                    }

                    values.Add(double.Parse(fields[batch ? "pairMedianNs" : "Mops"], CultureInfo.InvariantCulture));
                }
            }

            foreach (var (key, versions) in groups)
            {
                writer.WriteStartObject(key);
                var means = new Dictionary<string, double>(StringComparer.Ordinal);
                foreach (var (version, values) in versions)
                {
                    var mean = Mean(values);
                    means.Add(version, mean);
                    writer.WriteStartObject(version);
                    writer.WriteNumber("n", values.Count);
                    QueueConfirmationSummary.WriteNumber(writer, "mean", mean);
                    QueueConfirmationSummary.WriteNumber(writer, "median", PairedQueueSummary.Median([..values]));
                    QueueConfirmationSummary.WriteNumber(writer, "min", values.Min());
                    QueueConfirmationSummary.WriteNumber(writer, "max", values.Max());
                    writer.WriteStartArray("values");
                    foreach (var value in values)
                    {
                        QueueConfirmationSummary.WriteNumber(writer, null, value);
                    }

                    writer.WriteEndArray();
                    writer.WriteEndObject();
                }

                writer.WriteEndObject();
                if (targeted && means.Count != 3)
                {
                    continue;
                }

                var original = means["original"];
                var prior = means[targeted ? "prior" : "earlier"];
                var final = means[targeted ? "final" : "current"];
                var middle = targeted ? "P" : "E";
                var latest = targeted ? "N" : "C";
                var previousChange = Signed((final / prior - 1) * 100);
                var baselineChange = Signed((final / original - 1) * 100);
                report.WriteLine(FormattableString.Invariant($"{key}: O={original:F3} {middle}={prior:F3} {latest}={final:F3}; {latest}/{middle}={previousChange}% {latest}/O={baselineChange}%"));
            }

            writer.WriteEndObject();
        }

        writer.WriteEndObject();
        writer.Flush();
        using var output = File.Create(Path.Combine(directory, "summary.json"));
        content.WriteTo(output);
        output.WriteByte((byte)'\n');
    }

    private static string Signed(double value) => (double.IsNegative(value) ? "" : "+") + value.ToString("F2", CultureInfo.InvariantCulture);

    // Python statistics.mean sums exact binary fractions before rounding the quotient once.
    internal static double Mean(List<double> values)
    {
        BigInteger total = 0;
        foreach (var value in values)
        {
            if (!double.IsFinite(value))
            {
                throw new InvalidDataException("Expected a finite benchmark measurement.");
            }

            var bits = BitConverter.DoubleToUInt64Bits(value);
            var exponent = (int)((bits >> 52) & 2047);
            var fraction = bits & 0xfffffffffffffUL;
            var significand = exponent == 0 ? fraction : fraction | (1UL << 52);
            var units = (BigInteger)significand << Math.Max(0, exponent - 1);
            total += double.IsNegative(value) ? -units : units;
        }

        if (total.IsZero)
        {
            return 0;
        }

        var magnitude = BigInteger.Abs(total);
        var shift = Math.Max(0, (int)(magnitude / values.Count).GetBitLength() - 53);
        var denominator = (BigInteger)values.Count << shift;
        var significandMean = BigInteger.DivRem(magnitude, denominator, out var remainder);
        var comparison = (remainder * 2).CompareTo(denominator);
        if (comparison > 0 || (comparison == 0 && !significandMean.IsEven))
        {
            significandMean++;
        }

        return Math.ScaleB((double)(total.Sign * significandMean), shift - 1074);
    }
}
