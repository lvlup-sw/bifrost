using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Npgsql;
using TUnit.Core;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    static partial void ConfigureCapture(NpgsqlDataSource source, ref IDisposable? lifetime,
        ref Func<CancellationToken, Task>? install, ref Func<PostgresAllocator, NpgsqlTransaction, AllocationLease, Guid, DateTimeOffset, CancellationToken, Task>? capture)
    {
        var diagnostics = new ExecutionDiagnostics(source, ["bench"], _ => { });
        lifetime = diagnostics;
        install = diagnostics.InstallAsync;
        capture = async (allocator, tx, lease, id, startedAt, token) =>
        {
            diagnostics.RecordStart("bench");
            var result = await allocator.CompleteAndCommitWithDurationAsync(tx, "bench", lease,
                new(AllocationOutcomeKind.Succeeded, "{}"), diagnostics, id, startedAt, token);
            if (result.Status != OutcomeStatus.Applied) throw new InvalidOperationException("Unexpected allocation disposition.");
        };
    }

    internal sealed class RequiresBrowserControlAttribute() : SkipAttribute("Build the isolated #614 benchmark control before running.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(Environment.GetEnvironmentVariable("BIFROST_BROWSER_CONTROL") is null);
    }

    [Test]
    [NotInParallel]
    [RequiresInspectorBrowser]
    [RequiresBrowserControl]
    [Property("Consumer", "313")]
    public async Task UpgradeKeepsInspectorResponsive()
    {
        const string baseline = "59a77dda88ace8598725d3982db8a4a3fe16f641";
        var control = Environment.GetEnvironmentVariable("BIFROST_BROWSER_CONTROL") ?? throw new InvalidOperationException("Expected non-null value.");
        var capture = Environment.GetEnvironmentVariable("BIFROST_COMPARE_DIAGNOSTICS") == "1";
        var revision = Environment.GetEnvironmentVariable("BIFROST_REVISION");
        var evidence = Environment.GetEnvironmentVariable("BIFROST_EVIDENCE") ?? throw new InvalidOperationException("Expected non-null value.");
        var directory = Directory.CreateTempSubdirectory("bifrost-perf-");
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(15));
        var token = timeout.Token;
        var results = new List<BrowserSample>();
        var dll = typeof(WorkflowCoordinatorTests).Assembly.Location;
        var original = Path.Combine(control, "tests/Bifrost.Durable.Tests/bin/Release/net10.0/Bifrost.Durable.Tests.dll");
        await Assert.That((await File.ReadAllTextAsync(Path.Combine(control, "revision.txt"), token)).Trim()).IsEqualTo(baseline);
        var arm = Path.Combine(Path.GetDirectoryName(CurrentFile()) ?? throw new InvalidOperationException("Expected non-null value."), "WorkflowCoordinatorTests.BenchmarkArm.cs");
        var hash = Convert.ToHexStringLower(SHA256.HashData(await File.ReadAllBytesAsync(arm, token)));
        await Assert.That((await File.ReadAllTextAsync(Path.Combine(control, "arm.txt"), token)).Trim()).IsEqualTo(hash);
        foreach (int scale in new[] { 70, 700 })
        {
            await using var seed = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
            var root = Path.Combine(directory.FullName, scale.ToString(CultureInfo.InvariantCulture));
            using var provision = StartArm(original, root + "-seed", seed.ConnectionString, scale);
            await provision.WaitForExitAsync(token);
            await Assert.That(provision.ExitCode).IsEqualTo(0);
            await using var candidate = await seed.CloneAsync();
            using var before = StartArm(original, root + "-A", seed.ConnectionString, scale);
            using var after = StartArm(dll, root + "-B", candidate.ConnectionString, scale);
            try
            {
                var urls = new Dictionary<string, string>();
                await ReadArmUrlsAsync(token, root, before, after, urls);
                await MeasurePairsAsync(scale, root, before, after, urls);

                await Task.WhenAll(before.WaitForExitAsync(token), after.WaitForExitAsync(token));
                await Assert.That((before.ExitCode, after.ExitCode)).IsEqualTo((0, 0));
            }
            finally
            {
                ReleaseResources(before, after);
            }
        }

        directory.Delete(recursive: true);
        foreach (var scale in results.GroupBy(x => x.Scale))
        {
            foreach (var order in new[] { "AB", "BA", "both" })
            {
                await AssertPerformanceByOrderAsync(scale, order);
            }
        }

        async Task MeasurePairsAsync(int scale, string root, Process before, Process after, Dictionary<string, string> urls)
        {
            for (int pair = 0; pair < 6; pair++)
            {
                var order = pair % 2 == 0 ? "AB" : "BA";
                foreach (var key in order)
                {
                    var prefix = root + "-" + key + "-" + pair;
                    await File.WriteAllTextAsync(prefix + ".start", "start", token);
                    var report = await InBrowserAsync(urls[key.ToString()] + "/bifrost", BrowserMeasurement);
                    await File.WriteAllTextAsync(prefix + ".stop", "stop", token);
                    var dispatch = await WaitFileAsync(prefix + ".dispatch", key == 'A' ? before : after);
                    var stats = JsonSerializer.Deserialize<JsonElement>(dispatch);
                    await Assert.That(stats.GetProperty("captured").GetBoolean()).IsEqualTo(capture && key == 'B');
                    var measurements = JsonSerializer.Deserialize<double[][]>(report.Split("### Result")[1].Trim()) ?? throw new InvalidOperationException("Expected non-null value.");
                    var sample = new BrowserSample(scale, pair, order, key.ToString(), measurements[0], measurements[1],
                        measurements[2], stats.GetProperty("completed").GetInt32(), stats.GetProperty("seconds").GetDouble());
                    results.Add(sample);
                    await File.WriteAllTextAsync(Path.Combine(evidence, "313.json"), JsonSerializer.Serialize(new
                    {
                        id = "313", revision, baseline, hash, capture, results,
                    }), token);
                }
            }
        }

        static string CurrentFile([System.Runtime.CompilerServices.CallerFilePath] string path = "") => path;
        static double P95(double[] points) => points.Order().ElementAt((int)Math.Ceiling(points.Length * 0.95) - 1);
        static double Median(IEnumerable<double> values)
        {
            var sorted = values.Order().ToArray();
            return (sorted[sorted.Length / 2] + sorted[(sorted.Length - 1) / 2]) / 2;
        }

        Process StartArm(string path, string folder, string connection, int scale)
        {
            var start = new ProcessStartInfo("dotnet");
            start.ArgumentList.Add(path);
            start.ArgumentList.Add("--treenode-filter");
            start.ArgumentList.Add("/*/*/WorkflowCoordinatorTests/BrowserBenchmarkArm");
            start.ArgumentList.Add("--results-directory");
            start.ArgumentList.Add(folder);
            start.Environment["BIFROST_ARM_DIAGNOSTICS"] = capture && path == dll ? "1" : "0";
            start.Environment["BIFROST_BROWSER_ARM"] = folder;
            start.Environment["BIFROST_ALLOCATION_TEST_CONN"] = connection;
            start.Environment["BIFROST_INSPECTION_SCALE"] = scale.ToString(CultureInfo.InvariantCulture);
            return Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        }

        async Task<string> WaitFileAsync(string file, Process child)
        {
            string? contents = null;
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async ct =>
                {
                    if (File.Exists(file) && new FileInfo(file).Length > 0)
                    {
                        contents = await File.ReadAllTextAsync(file, ct);
                        return true;
                    }

                    if (child.HasExited) throw new InvalidOperationException("Benchmark child exited early.");
                    return false;
                },
                TimeSpan.FromMinutes(2),
                token);
            return TestValue.Required(contents);
        }

        static async ValueTask AssertPerformanceByOrderAsync(IGrouping<int, BrowserSample> scale, string? order)
        {
            var pairs = scale.Where(x => order == "both" || x.Order == order).GroupBy(x => x.Pair)
                .Select(p => (A: p.Single(x => x.Arm == "A"), B: p.Single(x => x.Arm == "B"))).ToList();
            await Assert.That(Median(pairs.Select(p => P95(p.B.Render) / P95(p.A.Render)))).IsLessThanOrEqualTo(1.10);
            await Assert.That(Median(pairs.Select(p => P95(p.B.Refresh) / P95(p.A.Refresh)))).IsLessThanOrEqualTo(1.10);
            await Assert.That(Median(pairs.Select(p => p.B.Completed / p.B.Seconds / (p.A.Completed / p.A.Seconds)))).IsGreaterThanOrEqualTo(0.95);
            await Assert.That(pairs.Max(p => P95(p.B.Search))).IsLessThan(250d);
        }

        static void ReleaseResources(Process before, Process after)
        {
            if (!before.HasExited) before.Kill(entireProcessTree: true);
            if (!after.HasExited) after.Kill(entireProcessTree: true);
        }

        async ValueTask ReadArmUrlsAsync(
            CancellationToken token,
            string root,
            Process before,
            Process after,
            Dictionary<string, string> urls)
        {
            foreach (var label in new[] { "A", "B" })
                urls[label] = await WaitFileAsync(root + "-" + label + ".url", label == "A" ? before : after);
        }
    }

    private sealed record BrowserSample(int Scale, int Pair, string Order, string Arm,
        double[] Render, double[] Refresh, double[] Search, int Completed, double Seconds);

    private const string BrowserMeasurement = """
        async page => {
          const render=[], refresh=[], search=[];
          for (let load=0; load<5; load++) {
            if (load) await page.reload();
            const samples=await page.evaluate(async () => {
              const summary = document.querySelector('#bf-search-summary');
              const form = document.querySelector('#bf-search');
              form.closest('details').open=true;
              form.elements.definition.value='job-1';
              const rows = document.querySelector('#bf-matches');
              const first=[], times=[], requests=[];
              const original=window.fetch;
              window.fetch=async (url, opts) => {
                const start=performance.now();
                const response=await original(url,opts);
                if(String(url).endsWith('/operations/runs')) requests.push(performance.now()-start);
                return response;
              };
              for(let i=0;i<21;i++) {
                const start=performance.now();
                await new Promise((resolve,reject) => {
                  const observer=new MutationObserver(() => {
                    if(summary.textContent.includes("Loading")) return;
                    observer.disconnect();
                    if(rows.children.length!==50 || Array.from(rows.children).some(r=>r.children[0].textContent!=='job-1'))
                      return reject(Error('wrong search result'));
                    rows.getBoundingClientRect();
                    resolve();
                  });
                  observer.observe(summary,{childList:true});
                  form.requestSubmit();
                });
                if(i===0) first.push(performance.now());
                else times.push(performance.now()-start);
              }
              return [first,times,requests];
            });
            render.push(...samples[0]); refresh.push(...samples[1]); search.push(...samples[2]);
          }
          return [render,refresh,search];
        }
        """;
}
