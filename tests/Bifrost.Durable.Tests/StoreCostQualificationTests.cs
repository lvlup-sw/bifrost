using System.IO.Compression;
using System.Security.Cryptography;
using System.Text.Json;

namespace Bifrost.Durable.Tests;

public sealed class StoreCostQualificationTests
{
    [Test]
    [Property("Consumer", "127")]
    public async Task IdleStatementAndWalCost() => await CheckAsync("127");

    [Test]
    [Property("Consumer", "140")]
    public async Task SustainedLoadHasBoundedCost() => await CheckAsync("140");

    private static async Task CheckAsync(string id)
    {
        var root = Environment.GetEnvironmentVariable("BIFROST_COST_" + id);
        Skip.When(string.IsNullOrEmpty(root), $"Run short_jobs.py --case {id} before qualifying.");
        var evidence = Environment.GetEnvironmentVariable("BIFROST_EVIDENCE") ?? throw new InvalidOperationException("Expected non-null value.");
        var report = Path.Combine(root!, id + ".json");
        using var document = JsonDocument.Parse(await File.ReadAllBytesAsync(report));
        var manifest = document.RootElement;
        await Assert.That(manifest.GetProperty("id").GetString()).IsEqualTo(id);
        await Assert.That(manifest.GetProperty("revision").GetString()).IsEqualTo(Environment.GetEnvironmentVariable("BIFROST_REVISION"));
        await Assert.That(manifest.GetProperty("baseline").GetString()).IsEqualTo("a45368c4682d205726dcb38779f5c51992fe96ee");
        var binaries = manifest.GetProperty("binaries");
        await Assert.That(binaries.GetProperty("A").GetProperty("BifrostBench.dll").GetString()).IsEqualTo(
            binaries.GetProperty("B").GetProperty("BifrostBench.dll").GetString());
        bool sparse = id == "127";
        int minutes = sparse ? 10 : 30;
        int jobs = sparse ? 10 : 180000;
        var pairs = manifest.GetProperty("cells").EnumerateArray().Single().GetProperty("pairs").EnumerateArray().ToArray();
        await Assert.That(pairs.Length).IsEqualTo(6);
        for (int i = 0; i < pairs.Length; i++)
        {
            await ProcessPairsAsync(id, root, evidence, sparse, minutes, jobs, pairs, i);
        }

        for (int phase = 0; phase < (sparse ? 2 : 1); phase++)
        {
            foreach (string metric in new[] { "sql", "wal", "seconds", "p95" })
            {
                if (metric == "p95" && sparse && phase == 0) continue;
                double Value(JsonElement item) => metric == "p95" ? item.GetProperty(metric).GetDouble()
                    : item.GetProperty("phases")[phase].GetProperty(metric).GetDouble();
                var ratios = ProcessMetric(pairs, phase, metric);
                double threshold = metric == "seconds" ? 1 / 0.95 : 1.10;
                await Assert.That(Median(ratios)).IsLessThanOrEqualTo(threshold);
                await ProcessOrderAsync(ratios, threshold);
            }
        }

        File.Copy(report, Path.Combine(evidence, id + ".json"));

        static async ValueTask ProcessPairsAsync(
            string id,
            string root,
            string evidence,
            bool sparse,
            int minutes,
            int jobs,
            JsonElement[] pairs,
            int i)
        {
            await Assert.That(pairs[i].GetProperty("order").GetString()).IsEqualTo(i % 2 == 0 ? "AB" : "BA");
            foreach (string label in new[] { "A", "B" })
            {
                var run = pairs[i].GetProperty(label);
                await Assert.That(run.GetProperty("screen").GetBoolean()).IsFalse();
                await Assert.That(run.GetProperty("id").GetString()).IsEqualTo(id);
                await Assert.That(run.GetProperty("settled").GetInt32()).IsEqualTo(jobs);
                await Assert.That(run.GetProperty("jobs").GetInt32()).IsEqualTo(jobs);
                await Assert.That(run.GetProperty("interval").GetInt32()).IsEqualTo(sparse ? 60000 : 100);
                await Assert.That(run.GetProperty("batch").GetInt32()).IsEqualTo(sparse ? 1 : 10);
                await Assert.That(run.GetProperty("seed").GetInt32()).IsEqualTo(140127);
                var phases = run.GetProperty("phases");
                await Assert.That(phases.GetArrayLength()).IsEqualTo(sparse ? 2 : 1);
                foreach (var phase in phases.EnumerateArray())
                {
                    await ProcessPhaseAsync(sparse, minutes, phase);
                }

                await Assert.That(phases[0].GetProperty("idle").GetBoolean()).IsEqualTo(sparse);
                await Assert.That(phases[sparse ? 1 : 0].GetProperty("idle").GetBoolean()).IsFalse();
                string file = $"{id}-{i}-{label}.json.gz";
                await Assert.That(run.GetProperty("samples").GetString()).IsEqualTo(file);
                var path = Path.Combine(root!, file);
                await using var raw = File.OpenRead(path);
                await Assert.That(Convert.ToHexStringLower(await SHA256.HashDataAsync(raw))).IsEqualTo(run.GetProperty("sha256").GetString());
                raw.Position = 0;
                await using var gzip = new GZipStream(raw, CompressionMode.Decompress);
                using var data = await JsonDocument.ParseAsync(gzip);
                var lag = data.RootElement.GetProperty("lag").EnumerateArray().Select(x => x.GetDouble()).Order().ToArray();
                await Assert.That(lag.Length).IsEqualTo(jobs);
                await Assert.That(lag[0]).IsGreaterThanOrEqualTo(0d);
                await Assert.That(run.GetProperty("p95").GetDouble()).IsEqualTo(lag[(int)Math.Ceiling(jobs * 0.95) - 1]);
                var ids = data.RootElement.GetProperty("ids").EnumerateArray().Select(x => x.GetGuid()).ToArray();
                await Assert.That(ids.Length).IsEqualTo(jobs);
                await Assert.That(ids.Distinct().Count()).IsEqualTo(jobs);
                File.Copy(path, Path.Combine(evidence, file));
            }

            static async ValueTask ProcessPhaseAsync(bool sparse, int minutes, JsonElement phase)
            {
                await Assert.That(phase.GetProperty("seconds").GetDouble()).IsGreaterThanOrEqualTo(minutes * 60d);
                await Assert.That(phase.GetProperty("sql").GetInt64()).IsGreaterThan(0L);
                await Assert.That(phase.GetProperty("wal").GetInt64()).IsGreaterThanOrEqualTo(0L);
                await Assert.That(phase.GetProperty("storeCpuNs").GetInt64()).IsGreaterThan(0L);
                await Assert.That(phase.GetProperty("workerCpuNs").GetInt64()).IsGreaterThan(0L);
                var samples = phase.GetProperty("samples").EnumerateArray().ToArray();
                await Assert.That(samples.Length).IsEqualTo(minutes);
                var backlog = samples.Select(s => s.GetProperty("backlog").GetDouble()).ToArray();
                var waits = samples.Select(s => s.GetProperty("poolMs").GetDouble()).ToArray();
                await Assert.That(backlog.Min()).IsGreaterThanOrEqualTo(0d);
                await Assert.That(backlog.Max()).IsLessThanOrEqualTo(sparse ? 1d : 100d);
                await Assert.That(Median(backlog.TakeLast(5))).IsLessThanOrEqualTo(Median(backlog.Take(5)) + (sparse ? 0 : 10));
                await Assert.That(Median(waits.TakeLast(5))).IsLessThanOrEqualTo(Median(waits.Take(5)) + 1);
            }
        }

        static double[]? ProcessMetric(JsonElement[] pairs, int phase, string metric)
        {
            var ratios = pairs.Select(p => Value(p.GetProperty("B")) / Math.Max(1e-9, Value(p.GetProperty("A")))).ToArray();

            return ratios;
        }

        static async ValueTask ProcessOrderAsync(double[] ratios, double threshold)
        {
            foreach (int order in new[] { 0, 1 })
            {
                await Assert.That(Median(ratios.Where((_, i) => i % 2 == order))).IsLessThanOrEqualTo(threshold);
            }
        }
    }

    private static double Median(IEnumerable<double> values)
    {
        var sorted = values.Order().ToArray();
        return (sorted[(sorted.Length - 1) / 2] + sorted[sorted.Length / 2]) / 2;
    }
}
