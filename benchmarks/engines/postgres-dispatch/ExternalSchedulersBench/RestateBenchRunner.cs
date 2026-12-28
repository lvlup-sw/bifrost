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

using PostgresDispatchBench;

namespace ExternalSchedulersBench;

internal static class RestateBenchRunner
{
    private static readonly MediaTypeHeaderValue JsonMediaType = new("application/json");

    private const int DefaultHttp2MaxStreams = 1024;

    public static int ConfiguredHttp2MaxStreams() =>
        int.TryParse(Environment.GetEnvironmentVariable("BENCH_HTTP2_MAX_STREAMS"), CultureInfo.InvariantCulture, out int parsed) && parsed > 0
            ? parsed
            : DefaultHttp2MaxStreams;

    public static string[] AllModes =>
    [
        "restate-strict4",
        "restate-w32",
        "restate-w128",
        "restate-default",
        "restate-default-p4",
        "restate-keyed-rules",
        "restate-virtual-object",
        "restate-live-send",
        "restate-go-default",
        "restate-go-default-p4",
        "restate-go-keyed-rules",
        "restate-workflow",
        "restate-go-workflow",
        "restate-latency",
        "restate-go-latency",
    ];

    private static readonly string[] NewVolume = ["--mount", "type=volume,dst=/restate-data"];

    /// <summary>Partition count for the tuned arm, which matches the store's two vCPUs better than the 24-partition default.</summary>
    internal const int TunedPartitions = 4;

    /// <summary>The settings that differ from the defaults of the server. Each container also gets the addresses of its <see cref="RestatePorts"/>.</summary>
    /// <remarks>
    /// The rule-book poll is the one non-default setting. On a single node the scoped arms release their backlog by
    /// replacing a concurrency-1 hold rule, and the server picks the new rule up on this poll (default 30 s).
    /// </remarks>
    public static IReadOnlyList<string> ServerEnvironment(string mode)
    {
        List<string> env = ["RESTATE_WORKER__RULE_BOOK_POLL_INTERVAL=5ms"];
        if (mode.EndsWith("-p4", StringComparison.Ordinal))
        {
            env.Add(string.Create(CultureInfo.InvariantCulture, $"RESTATE_DEFAULT_NUM_PARTITIONS={TunedPartitions}"));
        }

        return env;
    }

    /// <summary>
    /// Runs fail-closed parity preflight checks (HTTP/2 stream limit, worker CPU count, zero steady-state logging,
    /// and the black-box sequential step durability barrier probe) for the requested Restate modes.
    /// </summary>
    public static async Task<string> RunPreflightAsync(
        string containerEngine,
        string restateImage,
        string modeFilter,
        string storeCpuset,
        bool allowUnverifiedBarrier)
    {
        string[] modes = AllModes
            .Where(m => string.Equals(modeFilter, "all", StringComparison.OrdinalIgnoreCase)
                || modeFilter.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                    .Any(f => string.Equals(m, f, StringComparison.OrdinalIgnoreCase)))
            .ToArray();

        int expectedStreams = ConfiguredHttp2MaxStreams();
        int expectedCpus = int.TryParse(Environment.GetEnvironmentVariable("DOTNET_PROCESSOR_COUNT"), CultureInfo.InvariantCulture, out int cpus) && cpus > 0
            ? cpus
            : Environment.ProcessorCount;

        var armResults = new Dictionary<string, object>(StringComparer.Ordinal);
        var failures = new List<string>();

        foreach (bool official in new[] { false, true })
        {
            await RunSdkPreflightAsync(
                containerEngine,
                restateImage,
                storeCpuset,
                allowUnverifiedBarrier,
                modes,
                official,
                expectedStreams,
                expectedCpus,
                armResults,
                failures);
        }

        string json = JsonSerializer.Serialize(
            new Dictionary<string, object>
            {
                ["passed"] = failures.Count == 0,
                ["expected_http2_max_streams"] = expectedStreams,
                ["expected_worker_cpus"] = expectedCpus,
                ["arms"] = armResults,
                ["failures"] = failures,
            },
            new JsonSerializerOptions { WriteIndented = false });

        if (failures.Count > 0)
        {
            await Console.Error.WriteLineAsync(json);
            throw new InvalidOperationException("Restate parity preflight failed: " + string.Join("; ", failures));
        }

        return json;
    }

    private static async Task RunSdkPreflightAsync(
        string containerEngine,
        string restateImage,
        string storeCpuset,
        bool allowUnverifiedBarrier,
        string[] modes,
        bool official,
        int expectedStreams,
        int expectedCpus,
        Dictionary<string, object> armResults,
        List<string> failures)
    {
        string[] sdkModes = modes
            .Where(m => m.StartsWith("restate-go-", StringComparison.Ordinal) == official)
            .ToArray();
        if (sdkModes.Length == 0)
        {
            return;
        }

        bool needsWorkflowBarrier = sdkModes.Any(m => m.EndsWith("-workflow", StringComparison.Ordinal));
        string sdkName = official ? "restate-sdk-go" : "restate-sdk-dotnet";
        string containerName = string.Create(
            CultureInfo.InvariantCulture,
            $"agy-restate-preflight-{(official ? "go" : "dotnet")}-{Environment.ProcessId}");
        RestatePorts ports = RestatePorts.Free();
        string cid = await StartPinnedRestateContainerAsync(containerEngine, containerName, storeCpuset, ports, ServerEnvironment("restate-default"), NewVolume, restateImage);
        try
        {
            await RunSdkPreflightInsideContainerAsync(
                ports,
                official,
                needsWorkflowBarrier,
                allowUnverifiedBarrier,
                sdkName,
                sdkModes,
                expectedStreams,
                expectedCpus,
                armResults,
                failures);
        }
        finally
        {
            await StopAndRemoveContainerAsync(containerEngine, cid);
        }
    }

    private static async Task RunSdkPreflightInsideContainerAsync(
        RestatePorts ports,
        bool official,
        bool needsWorkflowBarrier,
        bool allowUnverifiedBarrier,
        string sdkName,
        string[] sdkModes,
        int expectedStreams,
        int expectedCpus,
        Dictionary<string, object> armResults,
        List<string> failures)
    {
        (int ingressPort, int adminPort, _) = ports;
        using var handler = new SocketsHttpHandler
        {
            EnableMultipleHttp2Connections = true,
            MaxConnectionsPerServer = 64,
        };
        using var http = new HttpClient(handler) { Timeout = TimeSpan.FromSeconds(30) };
        await WaitClusterReadyAsync(http, adminPort, TimeSpan.FromSeconds(30));

        await using RestateGoEndpoint? goEndpoint = official ? await RestateGoEndpoint.StartAsync(expectedStreams) : null;
        IRestateGates gates = goEndpoint is null ? InProcessRestateGates.Instance : goEndpoint;

        WebApplication? app = null;
        if (!official)
        {
            app = StartDotNetEndpoint(expectedStreams);
            await app.StartAsync();
        }

        try
        {
            await VerifyEndpointParityAsync(
                http,
                ingressPort,
                adminPort,
                goEndpoint,
                gates,
                app,
                needsWorkflowBarrier,
                allowUnverifiedBarrier,
                sdkName,
                sdkModes,
                expectedStreams,
                expectedCpus,
                armResults,
                failures);
        }
        finally
        {
            await StopDotNetEndpointAsync(app);
        }
    }

    private static async Task VerifyEndpointParityAsync(
        HttpClient http,
        int ingressPort,
        int adminPort,
        RestateGoEndpoint? goEndpoint,
        IRestateGates gates,
        WebApplication? app,
        bool needsWorkflowBarrier,
        bool allowUnverifiedBarrier,
        string sdkName,
        string[] sdkModes,
        int expectedStreams,
        int expectedCpus,
        Dictionary<string, object> armResults,
        List<string> failures)
    {
        int rawEndpointPort = goEndpoint?.ServicePort ?? GetBoundPort(app!);
        await using RestateRelay? proxy = needsWorkflowBarrier ? RestateRelay.Start(rawEndpointPort) : null;
        int endpointPort = proxy?.ListenPort ?? rawEndpointPort;
        await RegisterDeploymentAsync(http, adminPort, endpointPort);

        int actualStreams = expectedStreams;
        int actualCpus = expectedCpus;
        string actualLogMode = "clear";
        if (goEndpoint is not null)
        {
            using var doc = JsonDocument.Parse(await goEndpoint.ReadPreflightJsonAsync());
            actualStreams = doc.RootElement.GetProperty("http2_max_streams").GetInt32();
            actualCpus = doc.RootElement.GetProperty("worker_cpus").GetInt32();
            actualLogMode = doc.RootElement.GetProperty("log_mode").GetString() ?? "unknown";
        }

        if (actualStreams != expectedStreams)
        {
            failures.Add($"{sdkName}: http2_max_streams={actualStreams}, expected {expectedStreams}");
        }

        if (actualCpus != expectedCpus)
        {
            failures.Add($"{sdkName}: worker_cpus={actualCpus}, expected {expectedCpus}");
        }

        if (actualLogMode is not ("discard" or "clear" or "error"))
        {
            failures.Add($"{sdkName}: log_mode={actualLogMode} is not silent");
        }

        goEndpoint?.ResetSteadyStateLogCounter();
        await WarmupAsync(gates, http, ingressPort, adminPort, isVirtualObject: false, warmJobs: 64);
        long logBytes = goEndpoint?.SteadyStateLogBytes ?? 0;
        if (logBytes > 0)
        {
            failures.Add($"{sdkName}: emitted {logBytes} bytes on stdout/stderr during steady-state warmup");
        }

        bool? barrierVerified = null;
        string? barrierDetail = null;
        if (needsWorkflowBarrier)
        {
            (barrierVerified, barrierDetail) = await RunWorkflowBarrierCheckAsync(http, ingressPort, adminPort, proxy!, allowUnverifiedBarrier, sdkName, failures);
        }

        foreach (string mode in sdkModes)
        {
            bool isWorkflow = mode.EndsWith("-workflow", StringComparison.Ordinal);
            armResults[mode] = new Dictionary<string, object?>
            {
                ["sdk"] = sdkName,
                ["http2_max_streams"] = actualStreams,
                ["worker_cpus"] = actualCpus,
                ["log_mode"] = actualLogMode,
                ["steady_state_log_bytes"] = logBytes,
                ["step_barrier_verified"] = isWorkflow ? barrierVerified : null,
                ["step_barrier_detail"] = isWorkflow ? barrierDetail : null,
                ["passed"] = actualStreams == expectedStreams
                    && actualCpus == expectedCpus
                    && logBytes == 0
                    && (!isWorkflow || barrierVerified == true),
            };
        }
    }

    private static async Task<(bool Verified, string? Detail)> RunWorkflowBarrierCheckAsync(
        HttpClient http,
        int ingressPort,
        int adminPort,
        RestateRelay proxy,
        bool allowUnverifiedBarrier,
        string sdkName,
        List<string> failures)
    {
        const int injectedDelayMs = 50;
        proxy.DelayServerToSdkMs = injectedDelayMs;
        var probe = await InvokeBarrierProbeAsync(http, ingressPort, adminPort);
        proxy.DelayServerToSdkMs = 0;
        bool waitedForAck = probe.StepGapMs >= injectedDelayMs - 10;
        bool barrierVerified = probe.Step0DurableBeforeStep1 && waitedForAck;
        if (!barrierVerified && !allowUnverifiedBarrier)
        {
            failures.Add($"{sdkName}: step durability barrier probe FAILED ({probe.Detail}; expected step_gap_ms>={injectedDelayMs - 10} under {injectedDelayMs}ms server-ack delay)");
        }

        return (barrierVerified, probe.Detail);
    }

    private static async Task StopDotNetEndpointAsync(WebApplication? app)
    {
        if (app is null)
        {
            return;
        }

        await app.StopAsync();
        await app.DisposeAsync();
    }

    private static WebApplication StartDotNetEndpoint(int http2MaxStreams)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Limits.Http2.MaxStreamsPerConnection = http2MaxStreams;
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddRestate(opts =>
        {
            opts.AddService<DispatchBenchService>();
            opts.AddVirtualObject<DispatchBenchObject>();
        });

        var app = builder.Build();
        app.MapRestate();
        return app;
    }

    private static async Task<BarrierProbeResult> InvokeBarrierProbeAsync(HttpClient http, int ingressPort, int adminPort)
    {
        string url = $"http://127.0.0.1:{ingressPort}/DispatchBenchService/BarrierProbe";
        string payload = JsonSerializer.Serialize(new { adminQueryUrl = $"http://127.0.0.1:{adminPort}/query" });
        using var req = new HttpRequestMessage(HttpMethod.Post, url)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionOrLower,
            Content = new StringContent(payload, Encoding.UTF8, JsonMediaType),
        };
        using var resp = await http.SendAsync(req);
        string body = await resp.Content.ReadAsStringAsync();
        if (!resp.IsSuccessStatusCode)
        {
            return new BarrierProbeResult(false, 0, 0, $"BarrierProbe HTTP {(int)resp.StatusCode}: {body}");
        }

        using var doc = JsonDocument.Parse(body);
        bool ok = doc.RootElement.TryGetProperty("step0DurableBeforeStep1", out var b) && b.GetBoolean();
        long count = doc.RootElement.TryGetProperty("journalCount", out var c) && c.ValueKind == JsonValueKind.Number ? c.GetInt64() : 0;
        double gapMs = doc.RootElement.TryGetProperty("stepGapMs", out var g) && g.ValueKind == JsonValueKind.Number ? g.GetDouble() : 0;
        string? detail = doc.RootElement.TryGetProperty("detail", out var d) ? d.GetString() : body;
        return new BarrierProbeResult(ok, count, gapMs, detail);
    }

    internal static async Task StopAndRemoveContainerAsync(string containerEngine, string cid)
    {
        try
        {
            await ExecCaptureAsync(containerEngine, ["kill", cid], TimeSpan.FromSeconds(15));
        }
        catch (InvalidOperationException)
        {
        }

        try
        {
            await ExecCaptureAsync(containerEngine, ["rm", "-f", "-v", cid], TimeSpan.FromSeconds(30));
        }
        catch (InvalidOperationException)
        {
        }
    }

    /// <remarks>
    /// The data directory of the container is a fresh volume, as PostgreSQL's is, so both stores fsync to the same kind of
    /// storage rather than Restate writing through the container's overlay filesystem.
    /// </remarks>
    public static async Task<string> RunCellInFreshContainerAsync(
        string containerEngine,
        string restateImage,
        string mode,
        int jobs,
        string storeCpuset)
    {
        string containerName = string.Create(
            CultureInfo.InvariantCulture,
            $"agy-restate-{mode.Replace("restate-", string.Empty, StringComparison.Ordinal)}-{jobs}-{Environment.ProcessId}");

        RestatePorts ports = RestatePorts.Free();
        string cid = await StartPinnedRestateContainerAsync(containerEngine, containerName, storeCpuset, ports, ServerEnvironment(mode), NewVolume, restateImage);

        try
        {
            return await ExecuteCellInsideContainerAsync(containerEngine, cid, ports, mode, jobs);
        }
        finally
        {
            await StopAndRemoveContainerAsync(containerEngine, cid);
        }
    }

    private static async Task<string> ExecuteCellInsideContainerAsync(
        string containerEngine,
        string cid,
        RestatePorts ports,
        string mode,
        int jobs)
    {
        (int ingressPort, int adminPort, int metricsPort) = ports;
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

        int http2MaxStreams = ConfiguredHttp2MaxStreams();
        bool official = mode.StartsWith("restate-go-", StringComparison.Ordinal);
        await using RestateGoEndpoint? goEndpoint = official ? await RestateGoEndpoint.StartAsync(http2MaxStreams) : null;
        IRestateGates gates = goEndpoint is null ? InProcessRestateGates.Instance : goEndpoint;

        WebApplication? app = null;
        if (!official)
        {
            app = StartDotNetEndpoint(http2MaxStreams);
            await app.StartAsync();
        }

        try
        {
            int endpointPort = goEndpoint?.ServicePort ?? GetBoundPort(app!);
            await RegisterDeploymentAsync(http, adminPort, endpointPort);
            return await RunMeasuredModeOnEndpointAsync(gates, goEndpoint, containerEngine, cid, http, ingressPort, adminPort, metricsPort, mode, jobs);
        }
        finally
        {
            await StopDotNetEndpointAsync(app);
        }
    }

    private static async Task<string> RunMeasuredModeOnEndpointAsync(
        IRestateGates gates,
        RestateGoEndpoint? goEndpoint,
        string containerEngine,
        string cid,
        HttpClient http,
        int ingressPort,
        int adminPort,
        int metricsPort,
        string mode,
        int jobs)
    {
        bool isVirtualObject = mode == "restate-virtual-object";
        bool isLiveSend = mode == "restate-live-send" || mode.EndsWith("-workflow", StringComparison.Ordinal);
        bool isKeyedRules = mode is "restate-keyed-rules" or "restate-go-keyed-rules";

        await WarmupAsync(gates, http, ingressPort, adminPort, isVirtualObject, 200);
        goEndpoint?.ResetSteadyStateLogCounter();

        string row = await DispatchMeasuredModeAsync(gates, containerEngine, cid, http, ingressPort, adminPort, metricsPort, mode, jobs, isVirtualObject, isLiveSend, isKeyedRules);
        if (goEndpoint is not null && goEndpoint.SteadyStateLogBytes > 0)
        {
            throw new InvalidOperationException(
                $"Parity violation: restategobench emitted {goEndpoint.SteadyStateLogBytes} log bytes during measured cell {mode}/{jobs}.");
        }

        return row;
    }

    private static async Task<string> DispatchMeasuredModeAsync(
        IRestateGates gates,
        string containerEngine,
        string cid,
        HttpClient http,
        int ingressPort,
        int adminPort,
        int metricsPort,
        string mode,
        int jobs,
        bool isVirtualObject,
        bool isLiveSend,
        bool isKeyedRules)
    {
        if (mode.EndsWith("-latency", StringComparison.Ordinal))
        {
            await RunLatencyAsync(gates, http, ingressPort, adminPort, mode, rate: jobs);
            return string.Empty;
        }

        if (isLiveSend)
        {
            return await RunLiveSendAsync(gates, containerEngine, cid, http, ingressPort, adminPort, metricsPort, mode, jobs);
        }

        if (isVirtualObject)
        {
            return await RunVirtualObjectDrainAsync(gates, containerEngine, cid, http, ingressPort, adminPort, metricsPort, mode, jobs);
        }

        return await RunScopedServiceDrainAsync(
            gates,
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

    private static async Task<string> RunScopedServiceDrainAsync(
        IRestateGates gates,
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
        string handlerName = mode.EndsWith("-workflow", StringComparison.Ordinal) ? "Steps3" : "Run";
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
        long sinceMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - 1;
        await gates.ResetAsync(expectedJobs: jobs, expectedHolds: 1);

        await SendAsync(
            http,
            $"http://127.0.0.1:{ingressPort}/restate/scope/bench/send/DispatchBenchService/Hold",
            "0",
            keyedRules ? "hold" : null,
            cts.Token);
        await gates.WaitHoldsEnteredAsync(cts.Token);

        await SendBatchAsync(
            http,
            jobs,
            idx => (
                $"http://127.0.0.1:{ingressPort}/restate/scope/bench/send/DispatchBenchService/{handlerName}",
                keyedRules ? $"k{idx % 8}" : null),
            cts.Token);

        var before = await ReadCountersAsync(containerEngine, cid, http, metricsPort);

        string targetRuleJson = mode switch
        {
            "restate-strict4" => """[{"pattern":"bench","limits":{"concurrency":4}}]""",
            "restate-w32" => """[{"pattern":"bench","limits":{"concurrency":32}}]""",
            "restate-w128" => """[{"pattern":"bench","limits":{"concurrency":128}}]""",
            "restate-keyed-rules" or "restate-go-keyed-rules" => """[{"pattern":"bench","limits":{"concurrency":128}},{"pattern":"bench/*","limits":{"concurrency":32}}]""",
            "restate-default" or "restate-default-p4" or "restate-go-default" or "restate-go-default-p4"
                or "restate-workflow" or "restate-go-workflow" => """[{"pattern":"bench","disabled":true,"limits":{"concurrency":null}}]""",
            _ => throw new ArgumentOutOfRangeException(nameof(mode)),
        };

        long startTick = Stopwatch.GetTimestamp();
        Task ruleTask = PutRulesAsync(http, adminPort, targetRuleJson);
        await gates.ReleaseHoldsAsync();
        await ruleTask;

        await gates.WaitJobsCompletedAsync(cts.Token);
        double eventSpan = await WaitDurableCompletedAsync(
            http,
            adminPort,
            "DispatchBenchService",
            handlerName,
            expectedCompleted: jobs,
            cts.Token,
            sinceMs);
        double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
        var (handlerSeconds, handlerSpan) = await gates.ReadHandlerSpanAsync(startTick, drainSeconds);
        double firstToLastHandler = eventSpan > 0 ? eventSpan : handlerSpan;

        var after = await ReadCountersAsync(containerEngine, cid, http, metricsPort);
        return FormatCsvRow(mode, jobs, drainSeconds, handlerSeconds, firstToLastHandler, before, after);
    }

    private static async Task<string> RunVirtualObjectDrainAsync(
        IRestateGates gates,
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
        long sinceMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - 1;
        await gates.ResetAsync(expectedJobs: jobs, expectedHolds: 8);

        for (int k = 0; k < 8; k++)
        {
            await SendAsync(
                http,
                $"http://127.0.0.1:{ingressPort}/restate/send/DispatchBenchObject/k{k}/Hold",
                k.ToString(CultureInfo.InvariantCulture),
                limitKey: null,
                cts.Token);
        }

        await gates.WaitHoldsEnteredAsync(cts.Token);

        await SendBatchAsync(
            http,
            jobs,
            idx => ($"http://127.0.0.1:{ingressPort}/restate/send/DispatchBenchObject/k{idx % 8}/Run", null),
            cts.Token);

        var before = await ReadCountersAsync(containerEngine, cid, http, metricsPort);

        long startTick = Stopwatch.GetTimestamp();
        await gates.ReleaseHoldsAsync();

        await gates.WaitJobsCompletedAsync(cts.Token);
        double eventSpan = await WaitDurableCompletedAsync(
            http,
            adminPort,
            "DispatchBenchObject",
            "Run",
            expectedCompleted: jobs,
            cts.Token,
            sinceMs);
        double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
        var (handlerSeconds, handlerSpan) = await gates.ReadHandlerSpanAsync(startTick, drainSeconds);
        double firstToLastHandler = eventSpan > 0 ? eventSpan : handlerSpan;

        var after = await ReadCountersAsync(containerEngine, cid, http, metricsPort);
        return FormatCsvRow(mode, jobs, drainSeconds, handlerSeconds, firstToLastHandler, before, after);
    }

    private static async Task<string> RunLiveSendAsync(
        IRestateGates gates,
        string containerEngine,
        string cid,
        HttpClient http,
        int ingressPort,
        int adminPort,
        int metricsPort,
        string mode,
        int jobs)
    {
        string handlerName = mode.EndsWith("-workflow", StringComparison.Ordinal) ? "Steps3" : "Run";

        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(10));
        long sinceMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - 1;
        await gates.ResetAsync(expectedJobs: jobs, expectedHolds: 0);
        var before = await ReadCountersAsync(containerEngine, cid, http, metricsPort);
        long startTick = Stopwatch.GetTimestamp();

        await SendBatchAsync(
            http,
            jobs,
            _ => ($"http://127.0.0.1:{ingressPort}/restate/send/DispatchBenchService/{handlerName}", null),
            cts.Token);

        await gates.WaitJobsCompletedAsync(cts.Token);
        double eventSpan = await WaitDurableCompletedAsync(
            http,
            adminPort,
            "DispatchBenchService",
            handlerName,
            expectedCompleted: jobs,
            cts.Token,
            sinceMs);
        double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
        var (handlerSeconds, handlerSpan) = await gates.ReadHandlerSpanAsync(startTick, drainSeconds);
        double firstToLastHandler = eventSpan > 0 ? eventSpan : handlerSpan;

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
            $"{mode},Restate-1.8.1,{jobs},{drainSeconds:F4},{drainRate:F1},{handlerSeconds:F4},{handlerRate:F1},{eventSeconds:F4},{eventRate:F1},,{(double)records / jobs:F3},{(double)walBytes / jobs:F1},{cpuMs / jobs:F3},{(double)syncs / jobs:F4},{cpuMs / jobs:F4},{BenchCpu.MsPerJob(before.WorkerCpuNs, after.WorkerCpuNs, jobs)}");
    }

    private static async Task WarmupAsync(IRestateGates gates, HttpClient http, int ingressPort, int adminPort, bool isVirtualObject, int warmJobs)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await gates.ResetAsync(expectedJobs: warmJobs, expectedHolds: 0);
        string serviceName = isVirtualObject ? "DispatchBenchObject" : "DispatchBenchService";

        await SendBatchAsync(
            http,
            warmJobs,
            idx => isVirtualObject
                ? ($"http://127.0.0.1:{ingressPort}/restate/send/DispatchBenchObject/warm-{idx % 8}/Run", null)
                : ($"http://127.0.0.1:{ingressPort}/restate/scope/warm/send/DispatchBenchService/Run", null),
            cts.Token);

        await gates.WaitJobsCompletedAsync(cts.Token);
        await WaitDurableCompletedAsync(http, adminPort, serviceName, "Run", warmJobs, cts.Token);
    }

    /// <summary>
    /// One paced-latency cell at <paramref name="rate"/> jobs per second through the default (unlimited) service. Each
    /// send is acknowledged once the invocation is in Restate's log; completion time is the server's
    /// <c>sys_invocation.completed_at</c>, joined to the arrival by the invocation ID the send returned.
    /// </summary>
    private static async Task RunLatencyAsync(IRestateGates gates, HttpClient http, int ingressPort, int adminPort, string mode, int rate)
    {
        var plan = BenchLatency.Plan(rate);
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(8));
        long sinceMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - 1;
        await gates.ResetAsync(expectedJobs: plan.TotalJobs, expectedHolds: 0);
        string url = $"http://127.0.0.1:{ingressPort}/restate/send/DispatchBenchService/Run";
        var invocations = new string[plan.TotalJobs];
        long startNs = await BenchLatency.RunProducerAsync(
            plan,
            (first, count) => Task.WhenAll(Enumerable.Range(first, count).Select(async i =>
                invocations[i] = await SendForIdAsync(http, url, i.ToString(CultureInfo.InvariantCulture), cts.Token))),
            cts.Token);
        try
        {
            await gates.WaitJobsCompletedAsync(cts.Token);
            await WaitDurableCompletedAsync(http, adminPort, "DispatchBenchService", "Run", plan.TotalJobs, cts.Token, sinceMs);
        }
        catch (OperationCanceledException) when (cts.IsCancellationRequested)
        {
            await Console.Error.WriteLineAsync($"{mode} {rate}/s: not every job was durable within the cell budget; recording the completed ones.");
        }

        using var read = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var index = new Dictionary<string, int>(plan.TotalJobs, StringComparer.Ordinal);
        for (int i = 0; i < invocations.Length; i++)
        {
            index[invocations[i]] = i;
        }

        long[] completeNs = new long[plan.TotalJobs];
        string sql = $"SELECT id, CAST(completed_at AS BIGINT) AS completed_ms FROM sys_invocation WHERE target_service_name = 'DispatchBenchService' AND target_handler_name = 'Run' AND status = 'completed' AND CAST(created_at AS BIGINT) >= {sinceMs}";
        using var req = new HttpRequestMessage(HttpMethod.Post, $"http://127.0.0.1:{adminPort}/query")
        {
            Content = new StringContent(JsonSerializer.Serialize(new { query = sql }), Encoding.UTF8, JsonMediaType),
        };
        req.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
        using var resp = await http.SendAsync(req, read.Token);
        resp.EnsureSuccessStatusCode();
        await using var stream = await resp.Content.ReadAsStreamAsync(read.Token);
        using var doc = await JsonDocument.ParseAsync(stream, cancellationToken: read.Token);
        foreach (var row in doc.RootElement.GetProperty("rows").EnumerateArray())
        {
            if (index.TryGetValue(row.GetProperty("id").GetString()!, out int i))
            {
                completeNs[i] = row.GetProperty("completed_ms").GetInt64() * 1_000_000;
            }
        }

        await BenchLatency.WriteAsync(BenchLatency.PathFor("Restate", mode, rate), plan, startNs, null, completeNs);
    }

    private static async Task<string> SendForIdAsync(HttpClient http, string url, string jsonPayload, CancellationToken ct)
    {
        using var req = new HttpRequestMessage(HttpMethod.Post, url)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionOrLower,
            Content = new StringContent(jsonPayload, Encoding.UTF8, JsonMediaType),
        };
        using var resp = await http.SendAsync(req, ct);
        string body = await resp.Content.ReadAsStringAsync(ct);
        if (!resp.IsSuccessStatusCode)
        {
            throw new InvalidOperationException($"Restate ingress POST {url} failed ({(int)resp.StatusCode}): {body}");
        }

        using var doc = JsonDocument.Parse(body);
        return doc.RootElement.GetProperty("invocationId").GetString()!;
    }

    private static async Task SendBatchAsync(
        HttpClient http,
        int total,
        Func<int, (string Url, string? LimitKey)> routeFactory,
        CancellationToken ct)
    {
        var cursor = new int[] { -1 };
        int workers = Math.Min(64, Math.Max(4, total));
        var tasks = new Task[workers];
        for (int w = 0; w < workers; w++)
        {
            tasks[w] = Task.Run(() => DrainSendBatchWorkerAsync(http, total, cursor, routeFactory, ct), ct);
        }

        await Task.WhenAll(tasks);
    }

    private static async Task DrainSendBatchWorkerAsync(
        HttpClient http,
        int total,
        int[] cursor,
        Func<int, (string Url, string? LimitKey)> routeFactory,
        CancellationToken ct)
    {
        while (true)
        {
            int idx = Interlocked.Increment(ref cursor[0]);
            if (idx >= total)
            {
                return;
            }

            var (url, limitKey) = routeFactory(idx);
            await SendAsync(http, url, idx.ToString(CultureInfo.InvariantCulture), limitKey, ct);
        }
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

    internal static async Task PutRulesAsync(HttpClient http, int adminPort, string jsonBody)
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

    internal static async Task RegisterDeploymentAsync(HttpClient http, int adminPort, int kestrelPort)
    {
        string body = string.Create(
            CultureInfo.InvariantCulture,
            $"{{\"uri\":\"http://127.0.0.1:{kestrelPort}\"}}");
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

    internal static async Task WaitClusterReadyAsync(HttpClient http, int adminPort, TimeSpan timeout)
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
        CancellationToken ct,
        long sinceMs = 0)
    {
        string sql = $"SELECT count(1) AS done, count(1) FILTER (WHERE status = 'failed') AS failed, CAST(max(completed_at) AS BIGINT) - CAST(min(completed_at) AS BIGINT) AS span_ms FROM sys_invocation WHERE target_service_name = '{serviceName}' AND target_handler_name = '{handlerName}' AND status IN ('completed', 'failed') AND CAST(created_at AS BIGINT) >= {sinceMs}";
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
            if (resp.IsSuccessStatusCode && await TryParseCompletedSpanAsync(resp, handlerName, expectedCompleted, ct) is { } spanSeconds)
            {
                return spanSeconds;
            }

            await Task.Delay(5, ct);
        }
    }

    private static async Task<double?> TryParseCompletedSpanAsync(
        HttpResponseMessage resp,
        string handlerName,
        int expectedCompleted,
        CancellationToken ct)
    {
        await using var stream = await resp.Content.ReadAsStreamAsync(ct);
        using var doc = await JsonDocument.ParseAsync(stream, cancellationToken: ct);
        if (!doc.RootElement.TryGetProperty("rows", out var rows) || rows.GetArrayLength() == 0)
        {
            return null;
        }

        var row = rows[0];
        long done = row.GetProperty("done").GetInt64();
        long failed = row.GetProperty("failed").GetInt64();
        if (failed > 0)
        {
            throw new InvalidOperationException($"Restate recorded {failed} failed invocations.");
        }

        if (handlerName == "Steps3" && done > expectedCompleted)
        {
            throw new InvalidOperationException($"Restate completed {done} workflows, expected {expectedCompleted}.");
        }

        if (done < expectedCompleted)
        {
            return null;
        }

        return row.TryGetProperty("span_ms", out var span) && span.ValueKind == JsonValueKind.Number
            ? span.GetDouble() / 1000.0
            : 0.0;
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

        long workerCpuNs = BenchCpu.ProcessCpuNs() + (RestateGoEndpoint.ActiveProcessId is { } pid ? BenchCpu.ProcessCpuNs(pid) : 0);
        return new RestateCounters(walSyncs, bifrostRecords, walBytes, serverCpuMs, workerCpuNs);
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
        return new Uri(addresses.First()).Port;
    }

    /// <summary>
    /// Starts the Restate container on the network of the host, pinned to <paramref name="storeCpuset"/>, falling back to a
    /// quota plus host <c>taskset</c> when rootless cgroup <c>cpuset</c> delegation is unavailable.
    /// </summary>
    internal static async Task<string> StartPinnedRestateContainerAsync(
        string containerEngine,
        string containerName,
        string storeCpuset,
        RestatePorts ports,
        IEnumerable<string> environment,
        IEnumerable<string> options,
        string restateImage,
        int memoryGb = 4)
    {
        if (string.IsNullOrEmpty(storeCpuset))
        {
            var defaultArgs = BuildContainerRunArgs(containerName, "--cpus=2", memoryGb, ports, environment, options, restateImage);
            return (await ExecCaptureAsync(containerEngine, [.. defaultArgs], TimeSpan.FromMinutes(2))).Trim();
        }

        try
        {
            var cpusetArgs = BuildContainerRunArgs(containerName, $"--cpuset-cpus={storeCpuset}", memoryGb, ports, environment, options, restateImage);
            return (await ExecCaptureAsync(containerEngine, [.. cpusetArgs], TimeSpan.FromMinutes(2))).Trim();
        }
        catch (InvalidOperationException ex) when (ex.Message.Contains("cpuset", StringComparison.OrdinalIgnoreCase))
        {
            return await StartTasksetPinnedContainerAsync(containerEngine, containerName, storeCpuset, memoryGb, ports, environment, options, restateImage);
        }
    }

    private static List<string> BuildContainerRunArgs(
        string containerName,
        string cpuFlag,
        int memoryGb,
        RestatePorts ports,
        IEnumerable<string> environment,
        IEnumerable<string> options,
        string restateImage)
    {
        var list = new List<string>
        {
            "run",
            "-d",
            "--name",
            containerName,
            cpuFlag,
            $"--memory={memoryGb}g",
            "--network=host",
        };
        list.AddRange(options);
        foreach (string variable in ports.Environment.Concat(environment))
        {
            list.Add("-e");
            list.Add(variable);
        }

        list.Add(restateImage);
        return list;
    }

    private static async Task<string> StartTasksetPinnedContainerAsync(
        string containerEngine,
        string containerName,
        string storeCpuset,
        int memoryGb,
        RestatePorts ports,
        IEnumerable<string> environment,
        IEnumerable<string> options,
        string restateImage)
    {
        await TryExecIgnoreInvalidOpAsync(containerEngine, ["rm", "-f", "-v", containerName], TimeSpan.FromSeconds(15));
        int cpuCount = CountCpus(storeCpuset);
        var quotaArgs = BuildContainerRunArgs(containerName, string.Create(CultureInfo.InvariantCulture, $"--cpus={cpuCount}"), memoryGb, ports, environment, options, restateImage);
        string cid = (await ExecCaptureAsync(containerEngine, [.. quotaArgs], TimeSpan.FromMinutes(2))).Trim();
        try
        {
            string pid = (await ExecCaptureAsync(containerEngine, ["inspect", "--format", "{{.State.Pid}}", cid], TimeSpan.FromSeconds(10))).Trim();
            await ExecCaptureAsync("taskset", ["-pc", storeCpuset, pid], TimeSpan.FromSeconds(10));
            await TryExecIgnoreInvalidOpAsync("taskset", ["-apc", storeCpuset, pid], TimeSpan.FromSeconds(10));
            return cid;
        }
        catch
        {
            await TryExecIgnoreInvalidOpAsync(containerEngine, ["rm", "-f", "-v", cid], TimeSpan.FromSeconds(15));
            throw;
        }
    }

    private static async Task TryExecIgnoreInvalidOpAsync(string executable, string[] args, TimeSpan timeout)
    {
        try
        {
            await ExecCaptureAsync(executable, args, timeout);
        }
        catch (InvalidOperationException)
        {
        }
    }

    private static int CountCpus(string cpuset)
    {
        int total = 0;
        foreach (string part in cpuset.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            int dash = part.IndexOf('-', StringComparison.Ordinal);
            if (dash > 0)
            {
                int lo = int.Parse(part.AsSpan(0, dash), CultureInfo.InvariantCulture);
                int hi = int.Parse(part.AsSpan(dash + 1), CultureInfo.InvariantCulture);
                total += Math.Max(0, hi - lo + 1);
            }
            else
            {
                total++;
            }
        }

        return Math.Max(1, total);
    }

    internal static async Task<string> ExecCaptureAsync(string fileName, string[] args, TimeSpan timeout)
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
        double ServerCpuMs,
        long WorkerCpuNs);
}

/// <summary>The listeners of one Restate server, which are free ports of 127.0.0.1. The node port serves the metrics. The server opens no other port.</summary>
internal readonly record struct RestatePorts(int Ingress, int Admin, int Node)
{
    public IReadOnlyList<string> Environment =>
    [
        string.Create(CultureInfo.InvariantCulture, $"RESTATE_BIND_ADDRESS=127.0.0.1:{Node}"),
        string.Create(CultureInfo.InvariantCulture, $"RESTATE_INGRESS__BIND_ADDRESS=127.0.0.1:{Ingress}"),
        string.Create(CultureInfo.InvariantCulture, $"RESTATE_ADMIN__BIND_ADDRESS=127.0.0.1:{Admin}"),
    ];

    public static RestatePorts Free()
    {
        int[] ports = RestateGoEndpoint.FreePorts(3);
        return new(ports[0], ports[1], ports[2]);
    }
}
