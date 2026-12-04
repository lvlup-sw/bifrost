// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Apache License, Version 2.0.

using System.Globalization;
using Microsoft.VisualBasic.FileIO;

namespace Strategos.Benchmarks.Subsystems.Concurrency;

internal static class PairedQueueSummary
{
    private sealed record Group(string Scenario, int Workers, int Stripes, int Buffer, int Population, string Unit, string Variant);

    private sealed class Measurements
    {
        internal List<double> ProcessMedians { get; } = [];
        internal double? MaxBytesPerPair { get; set; }
    }

    internal static void Write(string directory, TextWriter output)
    {
        var host = File.ReadLines(Path.Combine(directory, "host.txt")).LastOrDefault();
        if (host?.StartsWith("Finished: ", StringComparison.Ordinal) != true)
        {
            throw new InvalidDataException($"Benchmark run did not finish: {directory}");
        }

        var groups = new Dictionary<Group, Measurements>();
        foreach (var run in Rows(Path.Combine(directory, "order.csv")))
        {
            // One process contributes one median even if its repetition count differs.
            var processes = new Dictionary<Group, List<double>>();
            foreach (var row in Rows(Path.Combine(directory, run["file"])))
            {
                var scenario = row["scenario"];
                var elapsed = Number(row, "elapsed_ns");
                var successes = Number(row, "successes");
                var drain = scenario is "whole" or "legacy-clock" or "dense" or "tail";
                var unit = drain ? "M removals/s" : scenario == "empty" ? "ns/attempt" : "ns/pair";
                var key = new Group(scenario, Integer(row, "workers"), Integer(row, "stripes"), Integer(row, "buffer"),
                    Integer(row, "population"), unit, run["variant"]);
                var rate = drain ? Ratio(successes * 1000.0, elapsed) : Ratio(elapsed, scenario == "empty" ? Number(row, "failed") : successes);
                if (!processes.TryGetValue(key, out var rates))
                {
                    processes.Add(key, rates = []);
                }

                rates.Add(rate);
                if (!groups.TryGetValue(key, out var measurements))
                {
                    groups.Add(key, measurements = new Measurements());
                }

                if (unit == "ns/pair")
                {
                    var bytes = Ratio(Number(row, "allocated_bytes"), successes);
                    measurements.MaxBytesPerPair = measurements.MaxBytesPerPair is { } maximum ? Math.Max(maximum, bytes) : bytes;
                }
            }

            foreach (var (key, rates) in processes)
            {
                groups[key].ProcessMedians.Add(Median(rates));
            }
        }

        output.Write("scenario,workers,stripes,buffer,population,unit,variant,processes,median,min_process_median,max_process_median,max_bytes_per_pair\n");
        foreach (var group in groups.OrderBy(x => x.Key.Scenario, StringComparer.Ordinal)
                     .ThenBy(x => x.Key.Workers).ThenBy(x => x.Key.Stripes).ThenBy(x => x.Key.Buffer)
                     .ThenBy(x => x.Key.Population).ThenBy(x => x.Key.Unit, StringComparer.Ordinal).ThenBy(x => x.Key.Variant, StringComparer.Ordinal))
        {
            var (key, measurements) = group;
            var rates = measurements.ProcessMedians;
            var bytes = measurements.MaxBytesPerPair?.ToString("F6", CultureInfo.InvariantCulture);
            output.Write(FormattableString.Invariant($"{Quote(key.Scenario)},{key.Workers},{key.Stripes},{key.Buffer},{key.Population},{key.Unit},{Quote(key.Variant)},{rates.Count},{Median(rates):F4},{rates.Min():F4},{rates.Max():F4},{bytes}\n"));
        }
    }

    private static IEnumerable<Dictionary<string, string>> Rows(string path)
    {
        using var csv = new TextFieldParser(path) { TextFieldType = FieldType.Delimited, TrimWhiteSpace = false };
        csv.SetDelimiters(",");
        var names = csv.ReadFields() ?? throw new InvalidDataException($"Missing CSV header in {path}");
        while (!csv.EndOfData)
        {
            var values = csv.ReadFields();
            if (values?.Length != names.Length)
            {
                throw new InvalidDataException($"Unexpected column count in {path}");
            }

            yield return names.Zip(values).ToDictionary(StringComparer.Ordinal);
        }
    }

    internal static double Median(List<double> values)
    {
        values.Sort();
        var middle = values.Count / 2;
        return values.Count % 2 == 0 ? (values[middle - 1] + values[middle]) / 2 : values[middle];
    }

    private static string Quote(string value) =>
        value.IndexOfAny([',', '"', '\r', '\n']) < 0 ? value : "\"" + value.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";

    private static int Integer(Dictionary<string, string> row, string name) => int.Parse(row[name], CultureInfo.InvariantCulture);
    private static long Number(Dictionary<string, string> row, string name) => long.Parse(row[name], CultureInfo.InvariantCulture);
    private static double Ratio(double numerator, long denominator) =>
        denominator == 0 ? throw new InvalidDataException("Zero denominator in benchmark measurement.") : numerator / denominator;
}
