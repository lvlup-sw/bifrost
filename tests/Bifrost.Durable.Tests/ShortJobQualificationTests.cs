using System.IO.Compression;
using System.Security.Cryptography;
using System.Text.Json;

namespace Bifrost.Durable.Tests;

public sealed class ShortJobQualificationTests
{
    // Opposite orderings must independently remain within the regression budget.
    [Test]
    [Property("Consumer", "415")]
    [RequiresShortJobs]
    public async Task ShortJobsDrainLargeBacklogs()
    {
        string root = Environment.GetEnvironmentVariable("BIFROST_SHORT_JOB_RESULTS")!;
        string evidence = Environment.GetEnvironmentVariable("BIFROST_EVIDENCE")!;
        var report = Path.Combine(root, "415.json");
        using var document = JsonDocument.Parse(await File.ReadAllBytesAsync(report));
        var manifest = document.RootElement;
        await Assert.That(manifest.GetProperty("revision").GetString()).IsEqualTo(Environment.GetEnvironmentVariable("BIFROST_REVISION"));
        await Assert.That(manifest.GetProperty("baseline").GetString()).IsEqualTo("a45368c4682d205726dcb38779f5c51992fe96ee");
        var binaries = manifest.GetProperty("binaries");
        await Assert.That(binaries.GetProperty("A").GetProperty("BifrostBench.dll").GetString()).IsEqualTo(
            binaries.GetProperty("B").GetProperty("BifrostBench.dll").GetString());
        var cells = manifest.GetProperty("cells").EnumerateArray().ToArray();
        await Assert.That(cells.Length).IsEqualTo(6);
        foreach (var jobs in new[] { 10000, 50000 })
        {
            foreach (var delay in new[] { 5, 20, 50 })
            {
                var cell = ProcessDelay(cells, jobs, delay);
                var pairs = cell.GetProperty("pairs").EnumerateArray().ToArray();
                await Assert.That(pairs.Length).IsEqualTo(6);
                var rates = new double[6];
                var latencies = new double[6];
                for (int i = 0; i < 6; i++)
                {
                    await Assert.That(pairs[i].GetProperty("order").GetString()).IsEqualTo(i % 2 == 0 ? "AB" : "BA");
                    var a = await CheckAsync(pairs[i].GetProperty("A"), "A");
                    var b = await CheckAsync(pairs[i].GetProperty("B"), "B");
                    rates[i] = b.Rate / a.Rate;
                    latencies[i] = b.Latency / a.Latency;

                    async Task<(double Rate, double Latency)> CheckAsync(JsonElement row, string variant)
                    {
                        await Assert.That(row.GetProperty("settled").GetInt32()).IsEqualTo(jobs);
                        await Assert.That(row.GetProperty("delay").GetInt32()).IsEqualTo(delay);
                        await Assert.That(row.GetProperty("workers").GetInt32()).IsEqualTo(128);
                        await Assert.That(row.GetProperty("pool").GetInt32()).IsEqualTo(16);
                        foreach (var metric in new[] { "seconds", "sql", "wal", "storeCpuNs", "workerCpuNs" })
                            await Assert.That(row.GetProperty(metric).GetDouble()).IsGreaterThan(0d);
                        var file = $"{jobs}-{delay}-{i}-{variant}.json.gz";
                        await Assert.That(row.GetProperty("samples").GetString()).IsEqualTo(file);
                        var path = Path.Combine(root, file);
                        await using var raw = File.OpenRead(path);
                        var digest = Convert.ToHexStringLower(await SHA256.HashDataAsync(raw));
                        await Assert.That(row.GetProperty("sha256").GetString()).IsEqualTo(digest);
                        raw.Position = 0;
                        await using var data = new GZipStream(raw, CompressionMode.Decompress);
                        using var samples = await JsonDocument.ParseAsync(data);
                        var ids = samples.RootElement.GetProperty("ids");
                        await Assert.That(ids.GetArrayLength()).IsEqualTo(jobs);
                        await Assert.That(ids.EnumerateArray().Select(item => item.GetGuid()).Distinct().Count()).IsEqualTo(jobs);
                        var lag = samples.RootElement.GetProperty("lag").EnumerateArray().Select(item => item.GetDouble()).Order().ToArray();
                        await Assert.That(lag.Length).IsEqualTo(jobs);
                        var seconds = row.GetProperty("seconds").GetDouble();
                        await Assert.That(lag[0] >= 0 && lag[^1] < seconds * 1000).IsTrue();
                        await Assert.That(row.GetProperty("p95").GetDouble()).IsEqualTo(lag[(jobs * 95 / 100) - 1]);
                        File.Copy(path, Path.Combine(evidence, file));
                        return (jobs / seconds, lag[(jobs * 95 / 100) - 1]);
                    }
                }

                await Assert.That(Median(rates)).IsGreaterThanOrEqualTo(0.95);
                await Assert.That(Median(latencies)).IsLessThanOrEqualTo(1.10);
                await ProcessOrderAsync(rates, latencies);
            }
        }

        File.Copy(report, Path.Combine(evidence, "415.json"));

        static JsonElement ProcessDelay(JsonElement[] cells, int jobs, int delay)
        {
            var cell = cells.Single(c => c.GetProperty("jobs").GetInt32() == jobs && c.GetProperty("delay").GetInt32() == delay);

            return cell;
        }

        static async ValueTask ProcessOrderAsync(double[] rates, double[] latencies)
        {
            foreach (var order in new[] { 0, 1 })
            {
                await Assert.That(Median(rates.Where((_, i) => i % 2 == order))).IsGreaterThanOrEqualTo(0.95);
                await Assert.That(Median(latencies.Where((_, i) => i % 2 == order))).IsLessThanOrEqualTo(1.10);
            }
        }
    }

    private static double Median(IEnumerable<double> data)
    {
        var sorted = data.Order().ToArray();
        return (sorted[(sorted.Length - 1) / 2] + sorted[sorted.Length / 2]) / 2;
    }

    internal sealed class RequiresShortJobsAttribute() : SkipAttribute("Run short_jobs.py before verifying ID 415.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("BIFROST_SHORT_JOB_RESULTS")));
    }
}
