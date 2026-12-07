// =============================================================================
// <copyright file="Program.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

namespace AgentsAndHttpIngress.Benchmarks;

/// <summary>
/// Entry point for the Track 6 Plane 6 and Plane 7 Release benchmark harness.
/// </summary>
public static class Program
{
    public static async Task Main(string[] args)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var metrics = new List<BenchmarkMetric>();

        metrics.AddRange(await StreamingBenchmark.RunAsync(cts.Token).ConfigureAwait(false));
        metrics.AddRange(await McpToolLoopBenchmark.RunAsync(cts.Token).ConfigureAwait(false));
        metrics.AddRange(await HttpIngressBenchmark.RunAsync(cts.Token).ConfigureAwait(false));
        metrics.AddRange(await SchedulingDueScanBenchmark.RunAsync(cts.Token).ConfigureAwait(false));

        var report = new
        {
            Runtime = Environment.Version.ToString(),
            Processors = Environment.ProcessorCount,
            Metrics = metrics,
        };

        var json = JsonSerializer.Serialize(
            report,
            new JsonSerializerOptions
            {
                WriteIndented = true,
                PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            });
        Console.WriteLine(json);
    }
}
