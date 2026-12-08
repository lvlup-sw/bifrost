using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

using Restate.Sdk;
using Restate.Sdk.Hosting;

namespace ExternalSchedulersBench;

internal static class RestateBenchRunner
{
    private static readonly MediaTypeHeaderValue JsonMediaType = new("application/json");

    public static string[] AllModes =>
    [
        "restate-strict4",
        "restate-w128",
        "restate-default",
        "restate-keyed-rules",
        "restate-virtual-object",
        "restate-live-send",
    ];

    /// <remarks>The container binds IPv4 explicitly: the image's default "[::]" listeners fail on hosts without IPv6.</remarks>
    public static async Task<string> RunCellInFreshContainerAsync(
        string containerEngine,
        string restateImage,
        string mode,
        int jobs)
    {
        string containerName = string.Create(
            CultureInfo.InvariantCulture,
            $"agy-restate-{mode.Replace("restate-", string.Empty, StringComparison.Ordinal)}-{jobs}-{Environment.ProcessId}");

        string cid = await ExecCaptureAsync(
            containerEngine,
            [
                "run",
                "-d",
                "--name",
                containerName,
                "--cpus=2",
                "--memory=4g",
                "--add-host=host.containers.internal:host-gateway",
                "-e",
                "RESTATE_WORKER__RULE_BOOK_POLL_INTERVAL=5ms",
                "-e",
                "RESTATE_BIND_ADDRESS=0.0.0.0:5122",
                "-e",
                "RESTATE_INGRESS__BIND_ADDRESS=0.0.0.0:8080",
                "-e",
                "RESTATE_ADMIN__BIND_ADDRESS=0.0.0.0:9070",
                "-e",
                "RESTATE_ADMIN__QUERY_ENGINE__PGSQL_BIND_ADDRESS=0.0.0.0:9071",
                "-p",
                "127.0.0.1::8080",
                "-p",
                "127.0.0.1::9070",
                "-p",
                "127.0.0.1::5122",
                restateImage,
            ],
            TimeSpan.FromMinutes(2));
        cid = cid.Trim();

        try
        {
            int ingressPort = await ReadMappedPortAsync(containerEngine, cid, "8080/tcp");
            int adminPort = await ReadMappedPortAsync(containerEngine, cid, "9070/tcp");
            int metricsPort = await ReadMappedPortAsync(containerEngine, cid, "5122/tcp");

            using var handler = new SocketsHttpHandler
            {
                EnableMultipleHttp2Connections = true,
                MaxConnectionsPerServer = 256,
                PooledConnectionIdleTimeout = TimeSpan.FromMinutes(2),
            };
            using var http = new HttpClient(handler)
            {
                Timeout = TimeSpan.FromSeconds(30),
            };

            await WaitClusterReadyAsync(http, adminPort, TimeSpan.FromSeconds(30));

            var builder = WebApplication.CreateSlimBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Limits.Http2.MaxStreamsPerConnection = 1024;
                kestrel.Listen(IPAddress.Any, 0, listen => listen.Protocols = HttpProtocols.Http2);
            });
            builder.Services.AddRestate(opts =>
            {
                opts.AddService<DispatchBenchService>();
                opts.AddVirtualObject<DispatchBenchObject>();
            });

            await using var app = builder.Build();
            app.MapRestate();
            await app.StartAsync();
            try
            {
                int kestrelPort = GetBoundPort(app);
                await RegisterDeploymentAsync(http, adminPort, kestrelPort);

                bool isVirtualObject = mode == "restate-virtual-object";
                bool isLiveSend = mode == "restate-live-send";
                bool isKeyedRules = mode == "restate-keyed-rules";

                await WarmupAsync(http, ingressPort, adminPort, isVirtualObject, 200);

                if (isLiveSend)
                {
                    return await RunLiveSendAsync(containerEngine, cid, http, ingressPort, adminPort, metricsPort, mode, jobs);
                }

                if (isVirtualObject)
                {
                    return await RunVirtualObjectDrainAsync(containerEngine, cid, http, ingressPort, adminPort, metricsPort, mode, jobs);
                }

                return await RunScopedServiceDrainAsync(
                    containerEngine,
                    cid,
                    http,
                    ingressPort,
                    adminPort,
                    metricsPort,
                    mode,
                    jobs,
                    isKeyedRules);
            }
            finally
            {
                await app.StopAsync();
            }
        }
        finally
        {
            try
            {
                await ExecCaptureAsync(containerEngine, ["rm", "-f", cid], TimeSpan.FromSeconds(30));
            }
            catch
            {
            }
        }
    }

    private static async Task<string> RunScopedServiceDrainAsync(
        string containerEngine,
        string cid,
        HttpClient http,
        int ingressPort,
        int adminPort,
        int metricsPort,
        string mode,
        int jobs,
        bool keyedRules)
    {
        if (keyedRules)
        {
            await PutRulesAsync(
                http,
                adminPort,
                """[{"pattern":"bench","limits":{"concurrency":1}},{"pattern":"bench/*","limits":{"concurrency":32}}]""");
        }
        else
        {
            await PutRulesAsync(
                http,
                adminPort,
                """[{"pattern":"bench","limits":{"concurrency":1}}]""");
        }

        await Task.Delay(80);

        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(8));
        RestateGates.Reset(expectedJobs: jobs, expectedHolds: 1);

        await SendAsync(
            http,
            $"http://127.0.0.1:{ingressPort}/restate/scope/bench/send/DispatchBenchService/Hold",
            "0",
            keyedRules ? "hold" : null,
            cts.Token);
        await RestateGates.WaitHoldsEnteredAsync(cts.Token);

        await SendBatchAsync(
            http,
            jobs,
            idx => (
                $"http://127.0.0.1:{ingressPort}/restate/scope/bench/send/DispatchBenchService/Run",
                keyedRules ? $"k{idx % 8}" : null),
            cts.Token);

        var before = await ReadCountersAsync(containerEngine, cid, http, metricsPort);

        string targetRuleJson = mode switch
        {
            "restate-strict4" => """[{"pattern":"bench","limits":{"concurrency":4}}]""",
            "restate-w128" => """[{"pattern":"bench","limits":{"concurrency":128}}]""",
            "restate-keyed-rules" => """[{"pattern":"bench","limits":{"concurrency":128}},{"pattern":"bench/*","limits":{"concurrency":32}}]""",
            "restate-default" => """[{"pattern":"bench","disabled":true,"limits":{"concurrency":null}}]""",
            _ => throw new ArgumentOutOfRangeException(nameof(mode)),
        };

        long startTick = Stopwatch.GetTimestamp();
        Task ruleTask = PutRulesAsync(http, adminPort, targetRuleJson);
        RestateGates.ReleaseHolds();
        await ruleTask;

        await RestateGates.WaitJobsCompletedAsync(cts.Token);
        double eventSpan = await WaitDurableCompletedAsync(
            http,
            adminPort,
            "DispatchBenchService",
            "Run",
            expectedCompleted: jobs + 200,
            cts.Token);
        double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
        double handlerSeconds = RestateGates.HandlerSecondsFrom(startTick, drainSeconds);
        double firstToLastHandler = RestateGates.FirstToLastHandlerSeconds(eventSpan > 0 ? eventSpan : handlerSeconds);

        var after = await ReadCountersAsync(containerEngine, cid, http, metricsPort);
        return FormatCsvRow(mode, jobs, drainSeconds, handlerSeconds, firstToLastHandler, before, after);
    }

    private static async Task<string> RunVirtualObjectDrainAsync(
        string containerEngine,
        string cid,
        HttpClient http,
        int ingressPort,
        int adminPort,
        int metricsPort,
        string mode,
        int jobs)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(8));
        RestateGates.Reset(expectedJobs: jobs, expectedHolds: 8);

        for (int k = 0; k < 8; k++)
        {
            await SendAsync(
                http,
                $"http://127.0.0.1:{ingressPort}/restate/send/DispatchBenchObject/k{k}/Hold",
                k.ToString(CultureInfo.InvariantCulture),
                limitKey: null,
                cts.Token);
        }

        await RestateGates.WaitHoldsEnteredAsync(cts.Token);

        await SendBatchAsync(
            http,
            jobs,
            idx => ($"http://127.0.0.1:{ingressPort}/restate/send/DispatchBenchObject/k{idx % 8}/Run", null),
            cts.Token);

        var before = await ReadCountersAsync(containerEngine, cid, http, metricsPort);

        long startTick = Stopwatch.GetTimestamp();
        RestateGates.ReleaseHolds();

        await RestateGates.WaitJobsCompletedAsync(cts.Token);
        double eventSpan = await WaitDurableCompletedAsync(
            http,
            adminPort,
            "DispatchBenchObject",
            "Run",
            expectedCompleted: jobs + 200,
            cts.Token);
        double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
        double handlerSeconds = RestateGates.HandlerSecondsFrom(startTick, drainSeconds);
        double firstToLastHandler = RestateGates.FirstToLastHandlerSeconds(eventSpan > 0 ? eventSpan : handlerSeconds);

        var after = await ReadCountersAsync(containerEngine, cid, http, metricsPort);
        return FormatCsvRow(mode, jobs, drainSeconds, handlerSeconds, firstToLastHandler, before, after);
    }

    private static async Task<string> RunLiveSendAsync(
        string containerEngine,
        string cid,
        HttpClient http,
        int ingressPort,
        int adminPort,
        int metricsPort,
        string mode,
        int jobs)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(8));
        RestateGates.Reset(expectedJobs: jobs, expectedHolds: 0);

        var before = await ReadCountersAsync(containerEngine, cid, http, metricsPort);
        long startTick = Stopwatch.GetTimestamp();

        await SendBatchAsync(
            http,
            jobs,
            _ => ($"http://127.0.0.1:{ingressPort}/restate/send/DispatchBenchService/Run", null),
            cts.Token);

        await RestateGates.WaitJobsCompletedAsync(cts.Token);
        double eventSpan = await WaitDurableCompletedAsync(
            http,
            adminPort,
            "DispatchBenchService",
            "Run",
            expectedCompleted: jobs + 200,
            cts.Token);
        double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
        double handlerSeconds = RestateGates.HandlerSecondsFrom(startTick, drainSeconds);
        double firstToLastHandler = RestateGates.FirstToLastHandlerSeconds(eventSpan > 0 ? eventSpan : handlerSeconds);

        var after = await ReadCountersAsync(containerEngine, cid, http, metricsPort);
        return FormatCsvRow(mode, jobs, drainSeconds, handlerSeconds, firstToLastHandler, before, after);
    }

    private static string FormatCsvRow(
        string mode,
        int jobs,
        double drainSeconds,
        double handlerSeconds,
        double eventSeconds,
        RestateCounters before,
        RestateCounters after)
    {
        long syncs = Math.Max(0, after.WalSyncs - before.WalSyncs);
        long records = Math.Max(0, after.BifrostRecords - before.BifrostRecords);
        long walBytes = Math.Max(0, after.WalBytes - before.WalBytes);
        double cpuMs = Math.Max(0.0, after.ServerCpuMs - before.ServerCpuMs);

        double drainRate = jobs / drainSeconds;
        double handlerRate = jobs / handlerSeconds;
        double eventRate = eventSeconds > 0 ? jobs / eventSeconds : handlerRate;

        return string.Create(
            CultureInfo.InvariantCulture,
            $"{mode},Restate-1.8.1,{jobs},{drainSeconds:F4},{drainRate:F1},{handlerSeconds:F4},{handlerRate:F1},{eventSeconds:F4},{eventRate:F1},{(double)syncs / jobs:F4},{(double)records / jobs:F3},{(double)walBytes / jobs:F1},{cpuMs / jobs:F3}");
    }

    private static async Task WarmupAsync(HttpClient http, int ingressPort, int adminPort, bool isVirtualObject, int warmJobs)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        RestateGates.Reset(expectedJobs: warmJobs, expectedHolds: 0);
        string serviceName = isVirtualObject ? "DispatchBenchObject" : "DispatchBenchService";

        await SendBatchAsync(
            http,
            warmJobs,
            idx => isVirtualObject
                ? ($"http://127.0.0.1:{ingressPort}/restate/send/DispatchBenchObject/warm-{idx % 8}/Run", null)
                : ($"http://127.0.0.1:{ingressPort}/restate/scope/warm/send/DispatchBenchService/Run", null),
            cts.Token);

        await RestateGates.WaitJobsCompletedAsync(cts.Token);
        await WaitDurableCompletedAsync(http, adminPort, serviceName, "Run", warmJobs, cts.Token);
    }

    private static async Task SendBatchAsync(
        HttpClient http,
        int total,
        Func<int, (string Url, string? LimitKey)> routeFactory,
        CancellationToken ct)
    {
        int next = -1;
        int workers = Math.Min(64, Math.Max(4, total));
        var tasks = new Task[workers];
        for (int w = 0; w < workers; w++)
        {
            tasks[w] = Task.Run(
                async () =>
                {
                    while (true)
                    {
                        int idx = Interlocked.Increment(ref next);
                        if (idx >= total)
                        {
                            break;
                        }

                        var (url, limitKey) = routeFactory(idx);
                        await SendAsync(http, url, idx.ToString(CultureInfo.InvariantCulture), limitKey, ct);
                    }
                },
                ct);
        }

        await Task.WhenAll(tasks);
    }

    private static async Task SendAsync(HttpClient http, string url, string jsonPayload, string? limitKey, CancellationToken ct)
    {
        using var req = new HttpRequestMessage(HttpMethod.Post, url)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionOrLower,
            Content = new StringContent(jsonPayload, Encoding.UTF8, JsonMediaType),
        };
        if (limitKey is not null)
        {
            req.Headers.TryAddWithoutValidation("x-restate-limit-key", limitKey);
        }

        using var resp = await http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct);
        if (!resp.IsSuccessStatusCode)
        {
            string body = await resp.Content.ReadAsStringAsync(ct);
            throw new InvalidOperationException($"Restate ingress POST {url} failed ({(int)resp.StatusCode}): {body}");
        }
    }

    private static async Task PutRulesAsync(HttpClient http, int adminPort, string jsonBody)
    {
        using var req = new HttpRequestMessage(HttpMethod.Put, $"http://127.0.0.1:{adminPort}/limits/rules")
        {
            Content = new StringContent(jsonBody, Encoding.UTF8, JsonMediaType),
        };
        using var resp = await http.SendAsync(req);
        if (!resp.IsSuccessStatusCode)
        {
            string err = await resp.Content.ReadAsStringAsync();
            throw new InvalidOperationException($"PUT /limits/rules failed ({(int)resp.StatusCode}): {err}");
        }
    }

    private static async Task RegisterDeploymentAsync(HttpClient http, int adminPort, int kestrelPort)
    {
        string body = string.Create(
            CultureInfo.InvariantCulture,
            $"{{\"uri\":\"http://host.containers.internal:{kestrelPort}\"}}");
        using var req = new HttpRequestMessage(HttpMethod.Post, $"http://127.0.0.1:{adminPort}/deployments")
        {
            Content = new StringContent(body, Encoding.UTF8, JsonMediaType),
        };
        using var resp = await http.SendAsync(req);
        if (!resp.IsSuccessStatusCode)
        {
            string err = await resp.Content.ReadAsStringAsync();
            throw new InvalidOperationException($"POST /deployments failed ({(int)resp.StatusCode}): {err}");
        }
    }

    private static async Task WaitClusterReadyAsync(HttpClient http, int adminPort, TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        while (true)
        {
            try
            {
                using var req = new HttpRequestMessage(HttpMethod.Post, $"http://127.0.0.1:{adminPort}/query")
                {
                    Content = new StringContent("""{"query":"SELECT count(1) AS cnt FROM sys_invocation"}""", Encoding.UTF8, JsonMediaType),
                };
                req.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
                using var resp = await http.SendAsync(req);
                if (resp.IsSuccessStatusCode)
                {
                    return;
                }
            }
            catch
            {
            }

            if (Stopwatch.GetElapsedTime(start) > timeout)
            {
                throw new TimeoutException("Restate cluster partitions did not become ready within timeout.");
            }

            await Task.Delay(150);
        }
    }

    private static async Task<double> WaitDurableCompletedAsync(
        HttpClient http,
        int adminPort,
        string serviceName,
        string handlerName,
        int expectedCompleted,
        CancellationToken ct)
    {
        string sql = $"SELECT count(1) AS done, count(1) FILTER (WHERE status = 'failed') AS failed FROM sys_invocation WHERE target_service_name = '{serviceName}' AND target_handler_name = '{handlerName}' AND status IN ('completed', 'failed')";
        string payload = JsonSerializer.Serialize(new { query = sql });

        while (true)
        {
            ct.ThrowIfCancellationRequested();
            using var req = new HttpRequestMessage(HttpMethod.Post, $"http://127.0.0.1:{adminPort}/query")
            {
                Content = new StringContent(payload, Encoding.UTF8, JsonMediaType),
            };
            req.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
            using var resp = await http.SendAsync(req, ct);
            if (resp.IsSuccessStatusCode)
            {
                await using var stream = await resp.Content.ReadAsStreamAsync(ct);
                using var doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct);
                if (doc.RootElement.TryGetProperty("rows", out var rows) && rows.GetArrayLength() > 0)
                {
                    var row = rows[0];
                    long done = row.GetProperty("done").GetInt64();
                    long failed = row.GetProperty("failed").GetInt64();
                    if (failed > 0)
                    {
                        throw new InvalidOperationException($"Restate recorded {failed} failed invocations.");
                    }

                    if (done >= expectedCompleted)
                    {
                        return 0.0;
                    }
                }
            }

            await Task.Delay(5, ct);
        }
    }

    private static async Task<RestateCounters> ReadCountersAsync(
        string containerEngine,
        string cid,
        HttpClient http,
        int metricsPort)
    {
        string metricsText = await http.GetStringAsync($"http://127.0.0.1:{metricsPort}/metrics");
        long walBytes = 0;
        long walSyncs = 0;
        long bifrostRecords = 0;

        foreach (string raw in metricsText.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            if (raw[0] == '#')
            {
                continue;
            }

            if (raw.StartsWith("restate_rocksdb_wal_bytes_total{", StringComparison.Ordinal))
            {
                walBytes += ParsePrometheusLong(raw);
            }
            else if (raw.StartsWith("restate_rocksdb_wal_synced_total{", StringComparison.Ordinal))
            {
                walSyncs += ParsePrometheusLong(raw);
            }
            else if (raw.StartsWith("restate_bifrost_sequencer_committed_records_total{", StringComparison.Ordinal))
            {
                bifrostRecords += ParsePrometheusLong(raw);
            }
        }

        string stat = await ExecCaptureAsync(containerEngine, ["exec", cid, "cat", "/proc/1/stat"], TimeSpan.FromSeconds(10));
        int closeParen = stat.LastIndexOf(')');
        string[] fields = stat[(closeParen + 2)..].Split(' ', StringSplitOptions.RemoveEmptyEntries);
        long utimeTicks = long.Parse(fields[11], CultureInfo.InvariantCulture);
        long stimeTicks = long.Parse(fields[12], CultureInfo.InvariantCulture);
        double serverCpuMs = (utimeTicks + stimeTicks) * 10.0;

        return new RestateCounters(walSyncs, bifrostRecords, walBytes, serverCpuMs);
    }

    private static long ParsePrometheusLong(string line)
    {
        int space = line.LastIndexOf(' ');
        if (space < 0)
        {
            return 0;
        }

        double val = double.Parse(line[(space + 1)..].Trim(), CultureInfo.InvariantCulture);
        return (long)Math.Round(val);
    }

    private static int GetBoundPort(WebApplication app)
    {
        var server = app.Services.GetRequiredService<IServer>();
        var addresses = server.Features.Get<IServerAddressesFeature>()?.Addresses
            ?? throw new InvalidOperationException("Missing Kestrel server addresses.");
        string first = addresses.First();
        return new Uri(first.Replace("0.0.0.0", "127.0.0.1", StringComparison.Ordinal)
            .Replace("[::]", "127.0.0.1", StringComparison.Ordinal)).Port;
    }

    private static async Task<int> ReadMappedPortAsync(string containerEngine, string cid, string portSpec)
    {
        string raw = await ExecCaptureAsync(containerEngine, ["port", cid, portSpec], TimeSpan.FromSeconds(10));
        string line = raw.Split('\n', StringSplitOptions.RemoveEmptyEntries)[0].Trim();
        return int.Parse(line.Split(':')[^1], CultureInfo.InvariantCulture);
    }

    private static async Task<string> ExecCaptureAsync(string fileName, string[] args, TimeSpan timeout)
    {
        var psi = new ProcessStartInfo
        {
            FileName = fileName,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        foreach (string a in args)
        {
            psi.ArgumentList.Add(a);
        }

        using var proc = Process.Start(psi) ?? throw new InvalidOperationException($"Failed to start {fileName}.");
        using var cts = new CancellationTokenSource(timeout);
        Task<string> stdoutTask = proc.StandardOutput.ReadToEndAsync(cts.Token);
        Task<string> stderrTask = proc.StandardError.ReadToEndAsync(cts.Token);
        await proc.WaitForExitAsync(cts.Token);
        string stdout = await stdoutTask;
        string stderr = await stderrTask;
        if (proc.ExitCode != 0)
        {
            throw new InvalidOperationException($"{fileName} {string.Join(' ', args)} failed ({proc.ExitCode}): {stderr}");
        }

        return stdout;
    }

    private readonly record struct RestateCounters(
        long WalSyncs,
        long BifrostRecords,
        long WalBytes,
        double ServerCpuMs);
}
