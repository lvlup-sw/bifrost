// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Apache License, Version 2.0.

using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace Strategos.Benchmarks.Subsystems.Concurrency;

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
            var versions = new Dictionary<string, List<double>>(StringComparer.Ordinal) { ["current"] = [], ["final"] = [] };
            for (var block = 0; block < 3; block++)
            {
                for (var slot = 0; slot < order.Length; slot++)
                {
                    var version = order[slot];
                    var file = Path.Combine(output, $"{payload}-{block}-{slot}-{version}.txt");
                    if (collect)
                    {
                        var start = new ProcessStartInfo("dotnet") { UseShellExecute = false, RedirectStandardOutput = true };
                        start.ArgumentList.Add(Path.Combine(root, "stripe-" + version, "Stripe.dll"));
                        start.ArgumentList.Add(payload);
                        start.Environment["DOTNET_TieredCompilation"] = "0";
                        using var log = File.Create(file);
                        using var process = Process.Start(start) ?? throw new IOException("Cannot start stripe diagnostic.");
                        await process.StandardOutput.BaseStream.CopyToAsync(log).ConfigureAwait(false);
                        await process.WaitForExitAsync().ConfigureAwait(false);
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

                    versions[version].Add(double.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture));
                }
            }

            writer.WriteStartObject(payload);
            var entries = new List<string>();
            foreach (var (version, values) in versions)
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
                entries.Add($"'{version}': {{'values': [{string.Join(", ", values.Select(QueueConfirmationSummary.Number))}], 'median': {QueueConfirmationSummary.Number(median)}}}");
            }

            writer.WriteEndObject();
            summaries.Add($"'{payload}': {{{string.Join(", ", entries)}}}");
        }

        writer.WriteEndObject();
        writer.Flush();
        File.WriteAllBytes(Path.Combine(output, "summary.json"), content.ToArray());
        report.WriteLine("{" + string.Join(", ", summaries) + "}");
    }
}
