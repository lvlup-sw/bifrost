// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace Bifrost.Benchmarks.Subsystems.Concurrency;

internal static partial class QueueStripeDiagnostic
{
    [GeneratedRegex(@"medianNs=([\d.]+)", RegexOptions.CultureInvariant)]
    private static partial Regex Measurement();

    internal static async Task RunAsync(string directory, bool collect, TextWriter report)
    {
        var root = Path.GetFullPath(directory);
        var output = Directory.CreateDirectory(Path.Combine(root, "stripe-diagnostic")).FullName;
        var summaries = new List<string>();
        string[] order = ["current", "final", "final", "current"];
        using var content = new MemoryStream();
        using var writer = new Utf8JsonWriter(content, new() { Indented = true });
        writer.WriteStartObject();
        foreach (var payload in new[] { "value", "reference" })
        {
            var versions = await CollectPayloadAsync(root, output, payload, order, collect);
            summaries.Add(WritePayloadSummary(writer, payload, versions));
        }

        writer.WriteEndObject();
        writer.Flush();
        File.WriteAllBytes(Path.Combine(output, "summary.json"), content.ToArray());
        report.WriteLine("{" + string.Join(", ", summaries) + "}");
    }

    private static async Task<Dictionary<string, List<double>>> CollectPayloadAsync(
        string root,
        string output,
        string payload,
        string[] order,
        bool collect)
    {
        var versions = new Dictionary<string, List<double>>(StringComparer.Ordinal) { ["current"] = [], ["final"] = [] };
        for (var block = 0; block < 3; block++)
        {
            for (var slot = 0; slot < order.Length; slot++)
            {
                var version = order[slot];
                var sample = await MeasureSlotAsync(root, output, payload, block, slot, version, collect);
                versions[version].Add(sample);
            }
        }

        return versions;
    }

    private static async Task<double> MeasureSlotAsync(
        string root,
        string output,
        string payload,
        int block,
        int slot,
        string version,
        bool collect)
    {
        var file = Path.Combine(output, $"{payload}-{block}-{slot}-{version}.txt");
        if (collect)
        {
            var start = new ProcessStartInfo("dotnet") { UseShellExecute = false, RedirectStandardOutput = true };
            start.ArgumentList.Add(Path.Combine(root, "stripe-" + version, "Stripe.dll"));
            start.ArgumentList.Add(payload);
            start.Environment["DOTNET_TieredCompilation"] = "0";
            using var log = File.Create(file);
            using var process = Process.Start(start) ?? throw new IOException("Cannot start stripe diagnostic.");
            await process.StandardOutput.BaseStream.CopyToAsync(log);
            await process.WaitForExitAsync();
            if (process.ExitCode != 0)
            {
                throw new InvalidDataException($"Stripe diagnostic exited {process.ExitCode} for {file}.");
            }
        }

        var match = Measurement().Match(File.ReadAllText(file));
        if (!match.Success)
        {
            throw new InvalidDataException($"Missing medianNs in {file}.");
        }

        return double.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture);
    }

    private static string WritePayloadSummary(Utf8JsonWriter writer, string payload, Dictionary<string, List<double>> versions)
    {
        writer.WriteStartObject(payload);
        var entries = new List<string>();
        foreach (var (version, values) in versions)
        {
            entries.Add(WriteVersionEntry(writer, version, values));
        }

        writer.WriteEndObject();
        return $"'{payload}': {{{string.Join(", ", entries)}}}";
    }

    private static string WriteVersionEntry(Utf8JsonWriter writer, string version, List<double> values)
    {
        writer.WriteStartObject(version);
        writer.WriteStartArray("values");
        foreach (var value in values)
        {
            QueueConfirmationSummary.WriteNumber(writer, null, value);
        }

        writer.WriteEndArray();
        var median = PairedQueueSummary.Median([..values]);
        QueueConfirmationSummary.WriteNumber(writer, "median", median);
        writer.WriteEndObject();
        return $"'{version}': {{'values': [{string.Join(", ", values.Select(QueueConfirmationSummary.Number))}], 'median': {QueueConfirmationSummary.Number(median)}}}";
    }
}
