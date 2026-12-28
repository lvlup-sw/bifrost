// =============================================================================
// <copyright file="OctoberCampaign.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.RegularExpressions;
using static System.FormattableString;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

internal sealed partial class OctoberCampaign(string campaign, string destination)
{
    internal static readonly string[] Workloads = ["UniformMixed5050", "SplitProducerConsumer", "NarrowKeyRange", "Drain"];
    internal static readonly int[] Threads = [1, 2, 4, 8, 16, 32, 64, 128];
    private static readonly int[] Pops = [10, 1000, 100000, 1000000];
    private static readonly string[] ServerKeys = ["kind", "target", "workload", "threads", "stickiness", "buffer"];
    private static readonly string[] LatencyKeys = ["kind", "method", "population", "buffer"];
    private static readonly string[] ValidationKeys = ["family", "version", "mode", "payload", "custom", "population", "buffer", "threads", "metric"];
    private readonly Groups server = new(ServerKeys);
    private readonly Groups latency = new(LatencyKeys, allocation: true);
    private readonly Groups validation = new(ValidationKeys, allocation: true, integerAllocation: true);
    private readonly Groups ratios = new(["workload", "threads"]);
    private readonly Groups doubling = new(["from_threads", "to_threads"]);

    internal void Write(TextWriter output)
    {
        Directory.CreateDirectory(destination);
        if (Read("exit-code.txt").Trim() != "0") throw new InvalidDataException("Campaign did not finish successfully.");
        ReadServer();
        Csv("server", server.Rows);
        ReadLatency();
        Csv("latency", latency.Rows);
        ReadControls();
        Csv("validation", validation.Rows);
        foreach (string wl in Workloads)
        {
            foreach (int t in Threads)
            {
                RecordWorkloadThreadRatios(wl, t);
            }
        }

        Csv("speedup", ratios.Rows);
        WriteCharts();
        WriteReport();
        output.WriteLine(Invariant($"Aggregated {server.Count} server, {latency.Count} latency, {validation.Count} control groups into {destination}"));
    }

    private void RecordWorkloadThreadRatios(string wl, int t)
    {
        var series = server.Find("scaling", "MultiQueueRelaxed", wl, t, 1, 0).Values;
        var baseline = server.Find("scaling", "LockingBaseline", wl, t, 1, 0).Values;
        foreach (var (a, b) in series.Zip(baseline))
        {
            ratios.Add(a / b, 0, wl, t);
        }

        if (wl != Workloads[0] || t <= 1)
        {
            return;
        }

        var prior = server.Find("scaling", "MultiQueueRelaxed", wl, t / 2, 1, 0).Values;
        foreach (var (a, b) in series.Zip(prior))
        {
            doubling.Add(a / b, 0, t / 2, t);
        }
    }

    private string Read(string file) => File.ReadAllText(Path.Combine(campaign, file));

    private static int Integer(string s) => int.Parse(s, CultureInfo.InvariantCulture);

    private static double Quantity(string input, bool bytes)
    {
        var text = input.Replace(",", string.Empty, StringComparison.Ordinal).Trim();
        if (bytes && text is "-" or "0" or "0 B" or "0.0 B") return 0;
        int space = text.LastIndexOf(' ');
        if (space < 0) throw new InvalidDataException($"Missing unit: {input}");
        double factor = (bytes, text[(space + 1)..]) switch
        {
            (true, "B") or (false, "ns") => 1,
            (true, "KB" or "kB") => 1024,
            (true, "MB") => 1048576,
            (false, "us" or "µs" or "μs") => 1000,
            (false, "ms") => 1e6,
            (false, "s") => 1e9,
            _ => throw new InvalidDataException($"Unknown unit: {input}"),
        };
        return CampaignSvg.Parse(text[..space]) * factor;
    }

    private void ReadServer()
    {
        for (int i = 1; i <= 4; i++)
        {
            foreach (var (kind, file, count) in new[] { ("scaling", "throughput.csv", 96), ("stickiness", "throughput-stickiness.csv", 32), ("buffered", "throughput-buffered-ab.csv", 64) })
            {
                ReadServerKind(i, kind, file, count);
            }
        }

        server.Require(192, 4);
    }

    private void ReadServerKind(int runIndex, string kind, string file, int expectedCount)
    {
        var path = Path.Combine(campaign, $"current-{runIndex}", kind, file);
        var rows = BenchmarkCsv.Rows(path, true).ToList();
        if (rows.Count != expectedCount)
        {
            throw new InvalidDataException($"Unexpected row count in {path}: {rows.Count}");
        }

        foreach (var row in rows)
        {
            server.Add(
                CampaignSvg.Parse(row["OpsPerSecond"]) / 1e6,
                0,
                kind,
                row["Target"],
                row["Workload"],
                Integer(row["ThreadCount"]),
                Integer(row["Stickiness"]),
                Integer(row.GetValueOrDefault("BufferCapacity", "0")));
        }
    }

    private void ReadLatency()
    {
        foreach (var (kind, count) in new[] { ("latency", 24), ("buffered-latency", 16) })
        {
            for (int i = 1; i <= 2; i++)
            {
                ReadLatencyRun(kind, count, i);
            }
        }

        latency.Require(40, 2);
    }

    private void ReadLatencyRun(string kind, int expectedCount, int runIndex)
    {
        var path = Path.Combine(campaign, $"{kind}-{runIndex}", "results");
        var rows = Directory.EnumerateFiles(path, "*-report.csv").SelectMany(file => BenchmarkCsv.Rows(file)).ToList();
        if (rows.Count != expectedCount)
        {
            throw new InvalidDataException($"Unexpected row count in {path}: {rows.Count}");
        }

        foreach (var row in rows)
        {
            latency.Add(
                Quantity(row["Mean"], false),
                Quantity(row["Allocated"], true),
                kind,
                row["Method"],
                Integer(row["Population"]),
                Integer(row.GetValueOrDefault("BufferCapacity", "0")));
        }
    }

    private void ReadControls()
    {
        var dir = Path.Combine(campaign, "logs");
        string[] logs = Directory.Exists(dir) ? Directory.GetFiles(dir, "validation-*.log") : [];
        Dictionary<string, string> entries = logs.Length > 0
            ? logs.ToDictionary(f => Path.GetFileName(f) ?? throw new InvalidOperationException($"Missing filename for '{f}'."), File.ReadAllText)
            : JsonSerializer.Deserialize<Dictionary<string, string>>(Read("validation-outputs.json"))
                ?? throw new InvalidOperationException("validation-outputs.json deserialized to null.");
        foreach (var (name, body) in entries.OrderBy(x => x.Key, StringComparer.Ordinal))
        {
            ParseControlEntry(name, body);
        }

        validation.Require(325, 6);
    }

    private void ParseControlEntry(string name, string body)
    {
        var match = Regex.Match(name, @"^validation-(\d+)-(\d+)-(original|current|old|preprofile)-(throughput|buffered-single|batch|batch-sparse|stripe)\.log$");
        if (!match.Success)
        {
            return;
        }

        string family = Integer(match.Groups[2].Value) <= 4 ? "original-comparison" : "optimization-comparison";
        string version = match.Groups[3].Value;
        string mode = match.Groups[4].Value;
        foreach (string line in body.Split('\n'))
        {
            RecordControlLine(family, version, mode, line);
        }
    }

    private void RecordControlLine(string family, string version, string mode, string line)
    {
        var fields = new Dictionary<string, string>();
        foreach (Match field in Regex.Matches(line, @"(\w+)=([^\s]+)"))
        {
            fields[field.Groups[1].Value] = field.Groups[2].Value;
        }

        foreach (var metric in new[] { "Mops", "pairMedianNs", "pairP90Ns", "stripeMedianNs", "medianNs" })
        {
            if (!fields.TryGetValue(metric, out var value))
            {
                continue;
            }

            validation.Add(
                CampaignSvg.Parse(value),
                Integer(fields["allocated"]),
                family,
                version,
                mode,
                fields.GetValueOrDefault("payload", "value"),
                fields.GetValueOrDefault("custom", "False"),
                Integer(fields.GetValueOrDefault("population", "4096")),
                Integer(fields.GetValueOrDefault("c", "0")),
                Integer(fields.GetValueOrDefault("threads", "1")),
                metric);
        }
    }

    private void Csv(string name, IEnumerable<Dictionary<string, object>> table)
    {
        using var stream = File.CreateText(Path.Combine(destination, $"{name}-summary.csv"));
        bool header = true;
        foreach (var row in table)
        {
            if (header)
            {
                stream.Write(string.Join(',', row.Keys) + "\n");
                header = false;
            }

            stream.Write(string.Join(',', row.Values.Select(v => v is double d ? QueueConfirmationSummary.Number(d) : Convert.ToString(v, CultureInfo.InvariantCulture))) + "\n");
        }
    }

    private void WriteReport()
    {
        using var cpuDoc = JsonDocument.Parse(Read("lscpu.json"));
        var cpu = new Dictionary<string, string>();
        foreach (var r in cpuDoc.RootElement.GetProperty("lscpu").EnumerateArray())
        {
            var field = r.GetProperty("field").GetString() ?? throw new InvalidDataException("Missing lscpu field.");
            var data = r.GetProperty("data").GetString() ?? throw new InvalidDataException("Missing lscpu data.");
            cpu[field.TrimEnd(':')] = data;
        }

        var os = Read("os-release.txt").Split('\n').First(s => s.StartsWith("PRETTY_NAME=", StringComparison.Ordinal))[12..].Trim('"');
        var commit = Read("commit.txt").Trim();
        var maximumAllocation = latency.Rows.Max(r => (double)r["max_allocated_bytes"]);
        WriteSummaryJson(cpu, commit, maximumAllocation);

        var ends = Workloads.Select(w => server.Find("scaling", "MultiQueueRelaxed", w, 64, 1, 0)).ToArray();
        var endpoints = Workloads.Select(w => ratios.Find(w, 64).Mean).ToArray();
        var headline = Workloads.Select((w, i) => Invariant($"| {w} | {ends[i].Mean:F2} ({ends[i].Values.Min():F2}–{ends[i].Values.Max():F2}) | {endpoints[i]:F2}× |"));
        string abstractText = Invariant($"At 64 threads, the relaxed queue averages {ends.Min(x => x.Mean):F1}–{ends.Max(x => x.Mean):F1} Mops/s across the four workloads, {endpoints.Min():F1}–{endpoints.Max():F1}× the synchronized BCL baseline on this host.");
        using var resourceStream = typeof(OctoberCampaign).Assembly.GetManifestResourceStream("OctoberCampaign.md")
            ?? throw new InvalidOperationException("Missing embedded resource OctoberCampaign.md.");
        using var reader = new StreamReader(resourceStream);
        string report = reader.ReadToEnd().Replace("{abstract}", abstractText, StringComparison.Ordinal).Replace("{commit}", commit, StringComparison.Ordinal).Replace("{cpu}", cpu["Model name"], StringComparison.Ordinal).Replace("{os}", os, StringComparison.Ordinal).Replace("{headline}", string.Join('\n', headline), StringComparison.Ordinal).Replace("{comparison}", Comparisons(false), StringComparison.Ordinal).Replace("{optimization}", Comparisons(true), StringComparison.Ordinal).Replace("{allocation}", CampaignSvg.Number(maximumAllocation, "G"), StringComparison.Ordinal);
        File.WriteAllText(Path.Combine(destination, "README.md"), report);
    }

    private void WriteSummaryJson(Dictionary<string, string> cpu, string commit, double maximumAllocation)
    {
        using var file = File.Create(Path.Combine(destination, "summary.json"));
        using var json = new Utf8JsonWriter(file, new() { Indented = true, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping });
        json.WriteStartObject();
        json.WritePropertyName("cpu");
        JsonSerializer.Serialize(json, cpu);
        json.WriteString("source_commit", commit);
        json.WriteNumber("server_groups", server.Count);
        json.WriteNumber("latency_groups", latency.Count);
        json.WriteNumber("validation_groups", validation.Count);
        QueueConfirmationSummary.WriteNumber(json, "max_bdn_allocated_bytes", maximumAllocation);
        foreach (var (property, groups) in new[] { ("server", server), ("latency", latency), ("validation", validation), ("speedups", ratios) })
        {
            WriteGroupRows(json, property, groups);
        }

        json.WriteEndObject();
    }

    private static void WriteGroupRows(Utf8JsonWriter json, string property, Groups groups)
    {
        json.WriteStartArray(property);
        foreach (var row in groups.Rows)
        {
            WriteSummaryRow(json, row);
        }

        json.WriteEndArray();
    }

    private static void WriteSummaryRow(Utf8JsonWriter json, Dictionary<string, object> row)
    {
        json.WriteStartObject();
        foreach (var (key, value) in row)
        {
            if (value is double number)
            {
                QueueConfirmationSummary.WriteNumber(json, key, number);
            }
            else if (value is int integer)
            {
                json.WriteNumber(key, integer);
            }
            else
            {
                json.WriteString(key, (string)value);
            }
        }

        json.WriteEndObject();
    }

    private string Comparisons(bool optimization)
    {
        var rows = new List<string>();
        void Add(string label, string older, string mode, string metric, string unit, int? population, int? capacity, int? threads, string? payload = null, string? custom = null)
        {
            double Mean(string version)
            {
                var matched = validation.Rows.Where(r =>
                    (string)r["family"] == (optimization ? "optimization-comparison" : "original-comparison") &&
                    (string)r["version"] == version && (string)r["mode"] == mode && (string)r["metric"] == metric &&
                    (!population.HasValue || (int)r["population"] == population) &&
                    (!capacity.HasValue || (int)r["buffer"] == capacity) &&
                    (!threads.HasValue || (int)r["threads"] == threads) &&
                    (payload is null || (string)r["payload"] == payload) &&
                    (custom is null || (string)r["custom"] == custom)).ToArray();
                return matched.Length == 1 ? (double)matched[0]["mean"] : throw new InvalidDataException($"Expected exactly one control for {label}, {version}.");
            }

            double a = Mean(older), b = Mean("current"), change = ((b / a) - 1) * 100;
            rows.Add(Invariant($"| {label} | {a:F2} | {b:F2} | {(change >= 0 ? "+" : "")}{change:F2}% | {unit} |"));
        }

        if (optimization)
        {
            Add("Inlining: dense 4-thread throughput", "old", "throughput", "Mops", "Mops/s", 4096, 0, 4);
            Add("Copy/guard: sparse buffered throughput", "preprofile", "buffered-single", "Mops", "Mops/s", 16, 16, 1);
            Add("Copy/guard: sparse buffered reference pair", "preprofile", "batch-sparse", "pairMedianNs", "ns/pair", 16, 16, null, "reference", "True");
            Add("Inlining: dense reference stripe proxy", "old", "batch", "stripeMedianNs", "ns/pair", 4096, 0, null, "reference", "True");
            Add("Inlining: independent reference stripe", "old", "stripe", "medianNs", "ns/pair", null, null, null, "reference");
        }
        else
        {
            Add("Dense, 4-thread throughput", "original", "throughput", "Mops", "Mops/s", 4096, 0, 4);
            Add("Sparse buffered reference pair", "original", "batch-sparse", "pairMedianNs", "ns/pair", 16, 16, null, "reference", "True");
            Add("Dense unbuffered reference stripe proxy", "original", "batch", "stripeMedianNs", "ns/pair", 4096, 0, null, "reference", "True");
            Add("Independent reference stripe", "original", "stripe", "medianNs", "ns/pair", null, null, null, "reference");
        }

        return string.Join('\n', rows);
    }

    private sealed class Measurements(object[] keys)
    {
        internal object[] Keys { get; } = keys;
        internal List<double> Values { get; } = [];
        internal double MaxBytes { get; set; }
        internal double Mean => QueueCampaignSummary.Mean(Values);
    }

    private sealed class Groups(string[] names, bool allocation = false, bool integerAllocation = false)
    {
        private readonly SortedDictionary<string, Measurements> map = new(StringComparer.Ordinal);
        internal int Count => map.Count;
        internal IEnumerable<Dictionary<string, object>> Rows => map.Values.Select(v =>
        {
            var row = names.Zip(v.Keys).ToDictionary();
            row.Add("n", v.Values.Count);
            row.Add("mean", v.Mean);
            row.Add("min", v.Values.Min());
            row.Add("max", v.Values.Max());
            if (allocation) row.Add("max_allocated_bytes", integerAllocation ? (object)(int)v.MaxBytes : v.MaxBytes);
            return row;
        });

        internal Measurements Find(params object[] key) => map[Key(key)];

        internal void Add(double value, double bytes, params object[] key)
        {
            if (!double.IsFinite(value) || value <= 0) throw new InvalidDataException("Measurements must be positive and finite.");
            if (!map.TryGetValue(Key(key), out var item)) map.Add(Key(key), item = new(key));
            item.Values.Add(value);
            item.MaxBytes = Math.Max(item.MaxBytes, bytes);
        }

        internal void Require(int count, int observations)
        {
            if (map.Count != count || map.Values.Any(item => item.Values.Count != observations))
                throw new InvalidDataException(Invariant($"Expected {count} groups of {observations} observations."));
        }

        private static string Key(object[] parts) => string.Join('\u001f', parts.Select(v => v is int n ? n.ToString("D10", CultureInfo.InvariantCulture) : (string)v));
    }
}
