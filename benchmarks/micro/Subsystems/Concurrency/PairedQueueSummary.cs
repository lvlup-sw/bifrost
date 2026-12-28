// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Globalization;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

internal static class PairedQueueSummary
{
    private sealed record Group(string Scenario, int Workers, int Stripes, int Buffer, int Population, string Unit, string Variant);

    private sealed class Measurements
    {
        internal List<double> ProcessMedians { get; } = [];
        internal double? MaxBytesPerPair { get; set; }
    }

    // One process contributes one median even if its repetition count differs.
    internal static void Write(string directory, TextWriter output)
    {
        var host = File.ReadLines(Path.Combine(directory, "host.txt")).LastOrDefault();
        if (host?.StartsWith("Finished: ", StringComparison.Ordinal) != true)
        {
            throw new InvalidDataException($"Benchmark run did not finish: {directory}");
        }

        var groups = new Dictionary<Group, Measurements>();
        foreach (var run in BenchmarkCsv.Rows(Path.Combine(directory, "order.csv")))
        {
            var processes = new Dictionary<Group, List<double>>();
            foreach (var row in BenchmarkCsv.Rows(Path.Combine(directory, run["file"])))
            {
                RecordRunRow(run, row, processes, groups);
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

    private static void RecordRunRow(
        Dictionary<string, string> run,
        Dictionary<string, string> row,
        Dictionary<Group, List<double>> processes,
        Dictionary<Group, Measurements> groups)
    {
        var scenario = row["scenario"];
        var elapsed = Number(row, "elapsed_ns");
        var successes = Number(row, "successes");
        var drain = scenario is "whole" or "legacy-clock" or "dense" or "tail";
        var unit = GetScenarioUnit(drain, scenario);
        var key = new Group(
            scenario,
            Integer(row, "workers"),
            Integer(row, "stripes"),
            Integer(row, "buffer"),
            Integer(row, "population"),
            unit,
            run["variant"]);
        var rate = ComputeScenarioRate(drain, scenario, elapsed, successes, row);
        if (!processes.TryGetValue(key, out var rates))
        {
            processes.Add(key, rates = []);
        }

        rates.Add(rate);
        if (!groups.TryGetValue(key, out var measurements))
        {
            groups.Add(key, measurements = new Measurements());
        }

        if (unit != "ns/pair")
        {
            return;
        }

        var bytes = Ratio(Number(row, "allocated_bytes"), successes);
        measurements.MaxBytesPerPair = measurements.MaxBytesPerPair is { } maximum ? Math.Max(maximum, bytes) : bytes;
    }

    private static string GetScenarioUnit(bool drain, string scenario)
    {
        if (drain)
        {
            return "M removals/s";
        }

        return scenario == "empty" ? "ns/attempt" : "ns/pair";
    }

    private static double ComputeScenarioRate(bool drain, string scenario, long elapsed, long successes, Dictionary<string, string> row)
    {
        if (drain)
        {
            return Ratio(successes * 1000.0, elapsed);
        }

        long count = scenario == "empty" ? Number(row, "failed") : successes;
        return Ratio(elapsed, count);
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
