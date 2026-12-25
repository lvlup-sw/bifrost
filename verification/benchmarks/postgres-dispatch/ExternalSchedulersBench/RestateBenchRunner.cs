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
        "restate-go-wf-fork4",
        "restate-go-wf-branch-loop",
        "restate-go-wf-saga-0",
        "restate-go-wf-saga-retry",
        "restate-go-wf-saga-compensate",
        "restate-go-wf-sleep-timers",
        "restate-go-wf-signal-late",
        "restate-go-c1-keyed-noisy-neighbor",
        "restate-go-wf-payload-io-matrix",
        "restate-latency",
        "restate-go-latency",
    ];

    private static bool IsSuiteAMode(string mode) =>
        mode is "restate-go-wf-fork4" or "restate-go-wf-branch-loop" or "restate-go-wf-saga-0" or "restate-go-wf-saga-retry" or "restate-go-wf-saga-compensate";

    private static bool IsSuiteBMode(string mode) =>
        mode is "restate-go-wf-sleep-timers" or "restate-go-wf-signal-late";

    public static bool IsSuiteCMode(string mode) =>
        mode is "restate-go-c1-keyed-noisy-neighbor" or "restate-go-wf-payload-io-matrix";

    /// <summary>Partition count for the tuned arm, which matches the store's two vCPUs better than the 24-partition default.</summary>
    private const int TunedPartitions = 4;

    /// <summary>Server environment shared by every arm; the tuned arm adds <see cref="ServerEnvironment"/>'s partition override.</summary>
    /// <remarks>
    /// The rule-book poll is the one non-default setting. On a single node the scoped arms release their backlog by
    /// replacing a concurrency-1 hold rule, and the server picks the new rule up on this poll (default 30 s).
    /// </remarks>
    public static IReadOnlyList<string> ServerEnvironment(string mode)
    {
        var env = new List<string>
        {
            "RESTATE_WORKER__RULE_BOOK_POLL_INTERVAL=5ms",
            "RESTATE_BIND_ADDRESS=0.0.0.0:5122",
            "RESTATE_INGRESS__BIND_ADDRESS=0.0.0.0:8080",
            "RESTATE_ADMIN__BIND_ADDRESS=0.0.0.0:9070",
            "RESTATE_ADMIN__QUERY_ENGINE__PGSQL_BIND_ADDRESS=0.0.0.0:9071",
        };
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
            string[] sdkModes = modes
                .Where(m => m.StartsWith("restate-go-", StringComparison.Ordinal) == official)
                .ToArray();
            if (sdkModes.Length == 0)
            {
                continue;
            }

            bool needsWorkflowBarrier = sdkModes.Any(m => m.EndsWith("-workflow", StringComparison.Ordinal));
            string sdkName = official ? "restate-sdk-go" : "restate-sdk-dotnet";
            string containerName = string.Create(
                CultureInfo.InvariantCulture,
                $"agy-restate-preflight-{(official ? "go" : "dotnet")}-{Environment.ProcessId}");
            string cid = await StartPinnedRestateContainerAsync(containerEngine, containerName, storeCpuset, "restate-default", restateImage);
            try
            {
                int ingressPort = await ReadMappedPortAsync(containerEngine, cid, "8080/tcp");
                int adminPort = await ReadMappedPortAsync(containerEngine, cid, "9070/tcp");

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
                    int rawEndpointPort = goEndpoint?.ServicePort ?? GetBoundPort(app!);
                    await using DelayingTcpProxy? proxy = needsWorkflowBarrier ? DelayingTcpProxy.Start(rawEndpointPort) : null;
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
                        const int injectedDelayMs = 50;
                        proxy!.DelayServerToSdkMs = injectedDelayMs;
                        var probe = await InvokeBarrierProbeAsync(http, ingressPort, adminPort);
                        proxy.DelayServerToSdkMs = 0;
                        bool waitedForAck = probe.StepGapMs >= injectedDelayMs - 10;
                        barrierVerified = probe.Step0DurableBeforeStep1 && waitedForAck;
                        barrierDetail = probe.Detail;
                        if (barrierVerified != true && !allowUnverifiedBarrier)
                        {
                            failures.Add($"{sdkName}: step durability barrier probe FAILED ({probe.Detail}; expected step_gap_ms>={injectedDelayMs - 10} under {injectedDelayMs}ms server-ack delay)");
                        }
                    }

                    bool needsSuiteABarrier = official && sdkModes.Any(IsSuiteAMode);
                    bool suiteAForkOk = false;
                    bool suiteABranchOk = false;
                    bool suiteASagaOk = false;
                    string? suiteADetail = null;
                    if (needsSuiteABarrier)
                    {
                        string queryUrl = string.Create(CultureInfo.InvariantCulture, $"http://127.0.0.1:{adminPort}/query");
                        using var probeReq = new HttpRequestMessage(HttpMethod.Post, $"http://127.0.0.1:{ingressPort}/DispatchBenchService/SuiteABarrierProbe")
                        {
                            Content = new StringContent(JsonSerializer.Serialize(new { adminQueryUrl = queryUrl }), Encoding.UTF8, JsonMediaType),
                        };
                        using var probeResp = await http.SendAsync(probeReq);
                        probeResp.EnsureSuccessStatusCode();
                        using var doc = JsonDocument.Parse(await probeResp.Content.ReadAsStringAsync());
                        suiteAForkOk = doc.RootElement.GetProperty("fork4Verified").GetBoolean();
                        suiteABranchOk = doc.RootElement.GetProperty("branchLoopVerified").GetBoolean();
                        suiteASagaOk = doc.RootElement.GetProperty("sagaCompensateVerified").GetBoolean();
                        suiteADetail = doc.RootElement.GetProperty("detail").GetString();
                        if ((!suiteAForkOk || !suiteABranchOk || !suiteASagaOk) && !allowUnverifiedBarrier)
                        {
                            failures.Add($"{sdkName}: Suite A barrier probe FAILED ({suiteADetail})");
                        }
                    }

                    bool needsSuiteBBarrier = official && sdkModes.Any(IsSuiteBMode);
                    bool suiteBSleepOk = false;
                    bool suiteBSignalOk = false;
                    string? suiteBDetail = null;
                    if (needsSuiteBBarrier && goEndpoint is not null)
                    {
                        await goEndpoint.ResetSuiteBAsync();
                        string queryUrl = string.Create(CultureInfo.InvariantCulture, $"http://127.0.0.1:{adminPort}/query");
                        using var resolveCts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                        Task resolver = Task.Run(async () =>
                        {
                            while (!resolveCts.Token.IsCancellationRequested)
                            {
                                string statsJson = await goEndpoint.ReadSuiteBStatsJsonAsync(resolveCts.Token);
                                using var statsDoc = JsonDocument.Parse(statsJson);
                                if (statsDoc.RootElement.TryGetProperty("awakeables", out var awks) &&
                                    awks.TryGetProperty("-999", out var awkIdEl))
                                {
                                    string awkId = awkIdEl.GetString()!;
                                    using var resReq = new HttpRequestMessage(
                                        HttpMethod.Post,
                                        $"http://127.0.0.1:{ingressPort}/restate/awakeables/{Uri.EscapeDataString(awkId)}/resolve")
                                    {
                                        Content = new StringContent("77", Encoding.UTF8, JsonMediaType),
                                    };
                                    using var resResp = await http.SendAsync(resReq, resolveCts.Token);
                                    resResp.EnsureSuccessStatusCode();
                                    return;
                                }

                                await Task.Delay(10, resolveCts.Token);
                            }
                        }, CancellationToken.None);

                        using var probeReq = new HttpRequestMessage(HttpMethod.Post, $"http://127.0.0.1:{ingressPort}/DispatchBenchService/SuiteBBarrierProbe")
                        {
                            Content = new StringContent(JsonSerializer.Serialize(new { adminQueryUrl = queryUrl }), Encoding.UTF8, JsonMediaType),
                        };
                        using var probeResp = await http.SendAsync(probeReq);
                        probeResp.EnsureSuccessStatusCode();
                        await resolver;
                        string rawStr = JsonSerializer.Deserialize<string>(await probeResp.Content.ReadAsStringAsync())!;
                        using var doc = JsonDocument.Parse(rawStr);
                        var armsEl = doc.RootElement.GetProperty("arms");
                        suiteBSleepOk = armsEl.GetProperty("restate-go-wf-sleep-timers").GetProperty("step_barrier_verified").GetBoolean();
                        suiteBSignalOk = armsEl.GetProperty("restate-go-wf-signal-late").GetProperty("step_barrier_verified").GetBoolean();
                        suiteBDetail = rawStr;
                        if ((!suiteBSleepOk || !suiteBSignalOk) && !allowUnverifiedBarrier)
                        {
                            failures.Add($"{sdkName}: Suite B barrier probe FAILED ({suiteBDetail})");
                        }
                    }

                    bool needsSuiteCBarrier = official && sdkModes.Any(IsSuiteCMode);
                    bool suiteCC1Ok = false;
                    bool suiteCC2Ok = false;
                    string? suiteCDetail = null;
                    if (needsSuiteCBarrier)
                    {
                        string queryUrl = string.Create(CultureInfo.InvariantCulture, $"http://127.0.0.1:{adminPort}/query");
                        using var probeReq = new HttpRequestMessage(HttpMethod.Post, $"http://127.0.0.1:{ingressPort}/DispatchBenchService/SuiteCBarrierProbe")
                        {
                            Content = new StringContent(JsonSerializer.Serialize(new { adminQueryUrl = queryUrl }), Encoding.UTF8, JsonMediaType),
                        };
                        using var probeResp = await http.SendAsync(probeReq);
                        probeResp.EnsureSuccessStatusCode();
                        using var doc = JsonDocument.Parse(await probeResp.Content.ReadAsStringAsync());
                        suiteCC1Ok = doc.RootElement.GetProperty("c1Ok").GetBoolean();
                        suiteCC2Ok = doc.RootElement.GetProperty("c2Ok").GetBoolean();
                        suiteCDetail = doc.RootElement.GetProperty("detail").GetString();
                        if ((!suiteCC1Ok || !suiteCC2Ok) && !allowUnverifiedBarrier)
                        {
                            failures.Add($"{sdkName}: Suite C barrier probe FAILED ({suiteCDetail})");
                        }
                    }

                    foreach (string mode in sdkModes)
                    {
                        bool isWorkflow = mode.EndsWith("-workflow", StringComparison.Ordinal);
                        bool isSuiteA = IsSuiteAMode(mode);
                        bool isSuiteB = IsSuiteBMode(mode);
                        bool isSuiteC = IsSuiteCMode(mode);
                        bool? modeBarrier = isWorkflow
                            ? barrierVerified
                            : isSuiteA
                                ? mode switch
                                {
                                    "restate-go-wf-fork4" => suiteAForkOk,
                                    "restate-go-wf-branch-loop" => suiteABranchOk,
                                    _ => suiteASagaOk,
                                }
                                : isSuiteB
                                    ? mode == "restate-go-wf-sleep-timers" ? suiteBSleepOk : suiteBSignalOk
                                    : isSuiteC
                                        ? mode == "restate-go-c1-keyed-noisy-neighbor" ? suiteCC1Ok : suiteCC2Ok
                                        : null;
                        string? modeDetail = isWorkflow ? barrierDetail : (isSuiteA ? suiteADetail : (isSuiteB ? suiteBDetail : (isSuiteC ? suiteCDetail : null)));
                        armResults[mode] = new Dictionary<string, object?>
                        {
                            ["sdk"] = sdkName,
                            ["http2_max_streams"] = actualStreams,
                            ["worker_cpus"] = actualCpus,
                            ["log_mode"] = actualLogMode,
                            ["steady_state_log_bytes"] = logBytes,
                            ["step_barrier_verified"] = modeBarrier,
                            ["step_barrier_detail"] = modeDetail,
                            ["passed"] = actualStreams == expectedStreams
                                && actualCpus == expectedCpus
                                && logBytes == 0
                                && (!(isWorkflow || isSuiteA || isSuiteB || isSuiteC) || modeBarrier == true),
                        };
                    }
                }
                finally
                {
                    if (app is not null)
                    {
                        await app.StopAsync();
                        await app.DisposeAsync();
                    }
                }
            }
            finally
            {
                await StopAndRemoveContainerAsync(containerEngine, cid);
            }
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

    private static WebApplication StartDotNetEndpoint(int http2MaxStreams)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Limits.Http2.MaxStreamsPerConnection = http2MaxStreams;
            kestrel.Listen(IPAddress.Any, 0, listen => listen.Protocols = HttpProtocols.Http2);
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

    /// <summary>
    /// Minimal TCP relay used only during preflight to inject a deterministic delay on server-to-SDK packets
    /// so BarrierProbe can distinguish a real RunCompletionNotification wait from fire-and-forget pipelining.
    /// </summary>
    private sealed class DelayingTcpProxy : IAsyncDisposable
    {
        private readonly System.Net.Sockets.TcpListener listener;
        private readonly CancellationTokenSource cts = new();
        private readonly Task acceptLoop;
        private int delayServerToSdkMs;

        private DelayingTcpProxy(System.Net.Sockets.TcpListener listener, int targetPort)
        {
            this.listener = listener;
            this.ListenPort = ((IPEndPoint)listener.LocalEndpoint).Port;
            this.acceptLoop = Task.Run(() => this.AcceptLoopAsync(targetPort));
        }

        public int ListenPort { get; }

        public int DelayServerToSdkMs
        {
            get => Volatile.Read(ref this.delayServerToSdkMs);
            set => Volatile.Write(ref this.delayServerToSdkMs, value);
        }

        public static DelayingTcpProxy Start(int targetPort)
        {
            var listener = new System.Net.Sockets.TcpListener(IPAddress.Any, 0);
            listener.Start();
            return new DelayingTcpProxy(listener, targetPort);
        }

        private async Task AcceptLoopAsync(int targetPort)
        {
            try
            {
                while (!this.cts.IsCancellationRequested)
                {
                    var inbound = await this.listener.AcceptTcpClientAsync(this.cts.Token);
                    _ = Task.Run(() => this.PumpConnectionAsync(inbound, targetPort));
                }
            }
            catch (OperationCanceledException)
            {
            }
            catch (ObjectDisposedException)
            {
            }
        }

        private async Task PumpConnectionAsync(System.Net.Sockets.TcpClient inbound, int targetPort)
        {
            using (inbound)
            using (var outbound = new System.Net.Sockets.TcpClient())
            {
                try
                {
                    await outbound.ConnectAsync(IPAddress.Loopback, targetPort, this.cts.Token);
                    var inStream = inbound.GetStream();
                    var outStream = outbound.GetStream();
                    var serverToSdk = this.CopyAsync(inStream, outStream, applyDelay: true);
                    var sdkToServer = this.CopyAsync(outStream, inStream, applyDelay: false);
                    await Task.WhenAny(serverToSdk, sdkToServer);
                }
                catch (IOException)
                {
                }
                catch (OperationCanceledException)
                {
                }
            }
        }

        private async Task CopyAsync(Stream src, Stream dst, bool applyDelay)
        {
            byte[] buf = new byte[16384];
            while (true)
            {
                int n = await src.ReadAsync(buf, this.cts.Token);
                if (n <= 0)
                {
                    break;
                }

                if (applyDelay)
                {
                    int delay = this.DelayServerToSdkMs;
                    if (delay > 0)
                    {
                        await Task.Delay(delay, this.cts.Token);
                    }
                }

                await dst.WriteAsync(buf.AsMemory(0, n), this.cts.Token);
                await dst.FlushAsync(this.cts.Token);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await this.cts.CancelAsync();
            this.listener.Stop();
            try
            {
                await this.acceptLoop;
            }
            catch (OperationCanceledException)
            {
            }

            this.cts.Dispose();
        }
    }

    private static async Task StopAndRemoveContainerAsync(string containerEngine, string cid)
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
    /// The container binds IPv4 explicitly: the image's default "[::]" listeners fail on hosts without IPv6. Its data
    /// directory is a fresh volume, as PostgreSQL's is, so both stores fsync to the same kind of storage rather than
    /// Restate writing through the container's overlay filesystem.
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

        string cid = await StartPinnedRestateContainerAsync(containerEngine, containerName, storeCpuset, mode, restateImage);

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

                bool isVirtualObject = mode == "restate-virtual-object";
                bool isLiveSend = mode == "restate-live-send" || mode.EndsWith("-workflow", StringComparison.Ordinal) || IsSuiteAMode(mode) || IsSuiteBMode(mode);
                bool isKeyedRules = mode is "restate-keyed-rules" or "restate-go-keyed-rules";

                await WarmupAsync(gates, http, ingressPort, adminPort, isVirtualObject, 200);
                goEndpoint?.ResetSteadyStateLogCounter();

                string row;
                if (mode.EndsWith("-latency", StringComparison.Ordinal))
                {
                    await RunLatencyAsync(gates, http, ingressPort, adminPort, mode, rate: jobs);
                    row = string.Empty;
                }
                else if (mode == "restate-go-c1-keyed-noisy-neighbor")
                {
                    row = await RunSuiteCC1KeyedAsync(containerEngine, cid, http, ingressPort, metricsPort, mode, jobs);
                }
                else if (mode == "restate-go-wf-payload-io-matrix")
                {
                    row = await RunSuiteCC2MatrixAsync(gates, containerEngine, cid, http, ingressPort, adminPort, metricsPort, mode, jobs);
                }
                else if (isLiveSend)
                {
                    row = await RunLiveSendAsync(gates, goEndpoint, containerEngine, cid, http, ingressPort, adminPort, metricsPort, mode, jobs);
                }
                else if (isVirtualObject)
                {
                    row = await RunVirtualObjectDrainAsync(gates, containerEngine, cid, http, ingressPort, adminPort, metricsPort, mode, jobs);
                }
                else
                {
                    row = await RunScopedServiceDrainAsync(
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

                if (goEndpoint is not null && goEndpoint.SteadyStateLogBytes > 0)
                {
                    throw new InvalidOperationException(
                        $"Parity violation: restategobench emitted {goEndpoint.SteadyStateLogBytes} log bytes during measured cell {mode}/{jobs}.");
                }

                return row;
            }
            finally
            {
                if (app is not null)
                {
                    await app.StopAsync();
                    await app.DisposeAsync();
                }
            }
        }
        finally
        {
            await StopAndRemoveContainerAsync(containerEngine, cid);
        }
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
        string handlerName = mode switch
        {
            "restate-go-wf-fork4" => "Fork4",
            "restate-go-wf-branch-loop" => "BranchLoop",
            "restate-go-wf-saga-0" or "restate-go-wf-saga-retry" or "restate-go-wf-saga-compensate" => "Saga",
            "restate-go-wf-sleep-timers" => "SleepTimer",
            "restate-go-wf-signal-late" => "SignalAwakeable",
            _ => mode.EndsWith("-workflow", StringComparison.Ordinal) ? "Steps3" : "Run",
        };
        string? sagaProfile = mode switch
        {
            "restate-go-wf-saga-0" => "saga-0",
            "restate-go-wf-saga-retry" => "saga-retry",
            "restate-go-wf-saga-compensate" => "saga-compensate",
            _ => null,
        };
        Func<int, string>? payloadFactory = sagaProfile is null
            ? null
            : idx => string.Create(CultureInfo.InvariantCulture, $"{{\"runId\":{idx},\"mode\":\"{sagaProfile}\"}}");

        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(10));
        long sinceMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - 1;
        await gates.ResetAsync(expectedJobs: jobs, expectedHolds: 0);
        if (IsSuiteBMode(mode) && goEndpoint is not null)
        {
            await goEndpoint.ResetSuiteBAsync(cts.Token);
        }

        var before = await ReadCountersAsync(containerEngine, cid, http, metricsPort);
        long startTick = Stopwatch.GetTimestamp();

        Task awakeableResolver = Task.CompletedTask;
        if (mode == "restate-go-wf-signal-late" && goEndpoint is not null)
        {
            awakeableResolver = Task.Run(async () =>
            {
                var resolved = new HashSet<string>(StringComparer.Ordinal);
                while (resolved.Count < jobs && !cts.Token.IsCancellationRequested)
                {
                    string statsJson = await goEndpoint.ReadSuiteBStatsJsonAsync(cts.Token);
                    using var doc = JsonDocument.Parse(statsJson);
                    var batch = new List<(int RunId, string AwkId)>();
                    if (doc.RootElement.TryGetProperty("awakeables", out var awks))
                    {
                        foreach (var prop in awks.EnumerateObject())
                        {
                            if (int.TryParse(prop.Name, CultureInfo.InvariantCulture, out int runId) && runId >= 0)
                            {
                                string awkId = prop.Value.GetString()!;
                                if (resolved.Add(awkId))
                                {
                                    batch.Add((runId, awkId));
                                }
                            }
                        }
                    }

                    if (batch.Count > 0)
                    {
                        await Task.WhenAll(batch.Select(async item =>
                        {
                            await goEndpoint.MarkSuiteBSentAsync(item.AwkId, cts.Token);
                            using var req = new HttpRequestMessage(
                                HttpMethod.Post,
                                $"http://127.0.0.1:{ingressPort}/restate/awakeables/{Uri.EscapeDataString(item.AwkId)}/resolve")
                            {
                                Content = new StringContent((100 + item.RunId).ToString(CultureInfo.InvariantCulture), Encoding.UTF8, JsonMediaType),
                            };
                            using var resp = await http.SendAsync(req, cts.Token);
                            resp.EnsureSuccessStatusCode();
                        }));
                    }
                    else
                    {
                        await Task.Delay(5, cts.Token);
                    }
                }
            }, CancellationToken.None);
        }

        await SendBatchAsync(
            http,
            jobs,
            _ => ($"http://127.0.0.1:{ingressPort}/restate/send/DispatchBenchService/{handlerName}", null),
            cts.Token,
            payloadFactory);

        await awakeableResolver;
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

    // The noisy tenant builds a backlog before the quiet tenants start sending requests.
    private static async Task<string> RunSuiteCC1KeyedAsync(
        string containerEngine,
        string cid,
        HttpClient http,
        int ingressPort,
        int metricsPort,
        string mode,
        int jobs)
    {
        int windowSec = int.TryParse(Environment.GetEnvironmentVariable("BENCH_C1_SECONDS"), CultureInfo.InvariantCulture, out int parsedSec) && parsedSec > 0
            ? parsedSec
            : 6;
        const int quietTenantCount = 10;
        int quietPerTenant = Math.Max(8, 10 * windowSec);
        int totalQuiet = quietTenantCount * quietPerTenant;
        int noisyInitial = Math.Max(256, jobs * 4);

        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(6));
        var before = await ReadCountersAsync(containerEngine, cid, http, metricsPort);
        long startTick = Stopwatch.GetTimestamp();

        await SendBatchAsync(
            http,
            noisyInitial,
            _ => ($"http://127.0.0.1:{ingressPort}/restate/send/C1TenantObject/noisy-0/RunWork", null),
            cts.Token);

        using var noisyCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);
        Task noisyFlood = Task.Run(async () =>
        {
            int seq = noisyInitial;
            while (!noisyCts.Token.IsCancellationRequested)
            {
                try
                {
                    await SendAsync(
                        http,
                        $"http://127.0.0.1:{ingressPort}/restate/send/C1TenantObject/noisy-0/RunWork",
                        seq.ToString(CultureInfo.InvariantCulture),
                        limitKey: null,
                        noisyCts.Token);
                    seq++;
                    await Task.Delay(5, noisyCts.Token);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }, CancellationToken.None);

        var quietLatencies = new System.Collections.Concurrent.ConcurrentBag<double>();
        var perTenantRates = new double[quietTenantCount];
        var quietTasks = new Task[quietTenantCount];
        for (int t = 0; t < quietTenantCount; t++)
        {
            int tenantIdx = t;
            quietTasks[t] = Task.Run(async () =>
            {
                string tenantUrl = $"http://127.0.0.1:{ingressPort}/C1TenantObject/quiet-{tenantIdx}/RunWork";
                long tenantStart = Stopwatch.GetTimestamp();
                double intervalMs = (windowSec * 1000.0) / quietPerTenant;
                for (int i = 0; i < quietPerTenant; i++)
                {
                    double dueMs = i * intervalMs;
                    double elapsedMs = Stopwatch.GetElapsedTime(tenantStart).TotalMilliseconds;
                    if (dueMs > elapsedMs + 1.0)
                    {
                        await Task.Delay(TimeSpan.FromMilliseconds(dueMs - elapsedMs), cts.Token);
                    }

                    long callStart = Stopwatch.GetTimestamp();
                    using var req = new HttpRequestMessage(HttpMethod.Post, tenantUrl)
                    {
                        Version = HttpVersion.Version20,
                        VersionPolicy = HttpVersionPolicy.RequestVersionOrLower,
                        Content = new StringContent(i.ToString(CultureInfo.InvariantCulture), Encoding.UTF8, JsonMediaType),
                    };
                    using var resp = await http.SendAsync(req, cts.Token);
                    resp.EnsureSuccessStatusCode();
                    string body = await resp.Content.ReadAsStringAsync(cts.Token);
                    int got = int.Parse(body.Trim(), CultureInfo.InvariantCulture);
                    if (got != i + 1)
                    {
                        throw new InvalidOperationException($"Restate C1 checksum mismatch for quiet-{tenantIdx}/{i}: got {got}, expected {i + 1}");
                    }

                    quietLatencies.Add(Stopwatch.GetElapsedTime(callStart).TotalMilliseconds);
                }

                double tenantSec = Math.Max(0.001, Stopwatch.GetElapsedTime(tenantStart).TotalSeconds);
                perTenantRates[tenantIdx] = quietPerTenant / tenantSec;
            }, cts.Token);
        }

        await Task.WhenAll(quietTasks);
        await noisyCts.CancelAsync();
        await noisyFlood;

        double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
        var after = await ReadCountersAsync(containerEngine, cid, http, metricsPort);

        double[] sorted = quietLatencies.ToArray();
        Array.Sort(sorted);
        double p50 = Percentile(sorted, 0.50);
        double p95 = Percentile(sorted, 0.95);
        double p99 = Percentile(sorted, 0.99);
        double jain = ComputeJain(perTenantRates);

        string baseRow = FormatCsvRow(mode, totalQuiet, drainSeconds, drainSeconds, drainSeconds, before, after);
        return string.Create(
            CultureInfo.InvariantCulture,
            $"{baseRow},{totalQuiet},64,2,{p50:F3},{p95:F3},{p99:F3},{p99:F3},,{jain:F4}");
    }

    private static async Task<string> RunSuiteCC2MatrixAsync(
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
        int[] payloads = ParseIntListEnv("BENCH_C2_PAYLOADS", [64, 4096, 32768]);
        int[] delays = ParseIntListEnv("BENCH_C2_DELAYS", [0, 10, 50]);
        var rows = new List<string>(payloads.Length * delays.Length);

        foreach (int payloadBytes in payloads)
        {
            foreach (int delayMs in delays)
            {
                using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(10));
                long sinceMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - 1;
                await gates.ResetAsync(expectedJobs: jobs, expectedHolds: 0);

                var before = await ReadCountersAsync(containerEngine, cid, http, metricsPort);
                long startTick = Stopwatch.GetTimestamp();

                await SendBatchAsync(
                    http,
                    jobs,
                    _ => ($"http://127.0.0.1:{ingressPort}/restate/send/DispatchBenchService/C2PayloadIo", null),
                    cts.Token,
                    idx => JsonSerializer.Serialize(new
                    {
                        runId = idx,
                        payload = BuildC2Payload(idx, payloadBytes),
                        delayMs,
                    }));

                await gates.WaitJobsCompletedAsync(cts.Token);
                double eventSpan = await WaitDurableCompletedAsync(
                    http,
                    adminPort,
                    "DispatchBenchService",
                    "C2PayloadIo",
                    expectedCompleted: jobs,
                    cts.Token,
                    sinceMs);
                double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
                var (handlerSeconds, handlerSpan) = await gates.ReadHandlerSpanAsync(startTick, drainSeconds);
                double firstToLastHandler = eventSpan > 0 ? eventSpan : handlerSpan;
                var after = await ReadCountersAsync(containerEngine, cid, http, metricsPort);

                string baseRow = FormatCsvRow(mode, jobs, drainSeconds, handlerSeconds, firstToLastHandler, before, after);
                rows.Add(string.Create(
                    CultureInfo.InvariantCulture,
                    $"{baseRow},{jobs},{payloadBytes},{delayMs},,,,,,"));
            }
        }

        return string.Join('\n', rows);
    }

    private static string BuildC2Payload(int runId, int targetBytes)
    {
        string prefix = string.Create(CultureInfo.InvariantCulture, $"run:{runId:D8}:");
        if (targetBytes <= prefix.Length)
        {
            return prefix[..targetBytes];
        }

        char fill = (char)('a' + (runId % 26));
        return prefix + new string(fill, targetBytes - prefix.Length);
    }

    private static int[] ParseIntListEnv(string envVar, int[] fallback)
    {
        string? raw = Environment.GetEnvironmentVariable(envVar);
        if (string.IsNullOrWhiteSpace(raw))
        {
            return fallback;
        }

        int[] parsed = raw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(s => int.TryParse(s, CultureInfo.InvariantCulture, out int v) ? v : -1)
            .Where(v => v >= 0)
            .ToArray();
        return parsed.Length > 0 ? parsed : fallback;
    }

    private static double Percentile(double[] sorted, double q)
    {
        if (sorted.Length == 0)
        {
            return 0.0;
        }

        int idx = Math.Clamp((int)Math.Ceiling(q * sorted.Length) - 1, 0, sorted.Length - 1);
        return sorted[idx];
    }

    private static double ComputeJain(double[] values)
    {
        if (values.Length == 0)
        {
            return 1.0;
        }

        double sum = 0.0;
        double sumSq = 0.0;
        foreach (double v in values)
        {
            sum += v;
            sumSq += v * v;
        }

        return sumSq <= 0.0 ? 1.0 : (sum * sum) / (values.Length * sumSq);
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
        CancellationToken ct,
        Func<int, string>? payloadFactory = null)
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
                        string payload = payloadFactory is not null ? payloadFactory(idx) : idx.ToString(CultureInfo.InvariantCulture);
                        await SendAsync(http, url, payload, limitKey, ct);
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

                    if (handlerName == "Steps3" && done > expectedCompleted)
                    {
                        throw new InvalidOperationException($"Restate completed {done} workflows, expected {expectedCompleted}.");
                    }

                    if (done >= expectedCompleted)
                    {
                        return row.TryGetProperty("span_ms", out var span) && span.ValueKind == JsonValueKind.Number
                            ? span.GetDouble() / 1000.0
                            : 0.0;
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
        string first = addresses.First();
        return new Uri(first.Replace("0.0.0.0", "127.0.0.1", StringComparison.Ordinal)
            .Replace("[::]", "127.0.0.1", StringComparison.Ordinal)).Port;
    }

    /// <summary>
    /// Starts the Restate container pinned to <paramref name="storeCpuset"/>, falling back to a quota plus host
    /// <c>taskset</c> when rootless cgroup <c>cpuset</c> delegation is unavailable.
    /// </summary>
    private static async Task<string> StartPinnedRestateContainerAsync(
        string containerEngine,
        string containerName,
        string storeCpuset,
        string mode,
        string restateImage)
    {
        List<string> BuildArgs(string cpuFlag)
        {
            var list = new List<string>
            {
                "run",
                "-d",
                "--name",
                containerName,
                cpuFlag,
                "--memory=4g",
                "--mount",
                "type=volume,dst=/restate-data",
                "--add-host=host.containers.internal:host-gateway",
            };
            foreach (string variable in ServerEnvironment(mode))
            {
                list.Add("-e");
                list.Add(variable);
            }

            list.AddRange(["-p", "127.0.0.1::8080", "-p", "127.0.0.1::9070", "-p", "127.0.0.1::5122", restateImage]);
            return list;
        }

        if (string.IsNullOrEmpty(storeCpuset))
        {
            return (await ExecCaptureAsync(containerEngine, [.. BuildArgs("--cpus=2")], TimeSpan.FromMinutes(2))).Trim();
        }

        try
        {
            return (await ExecCaptureAsync(containerEngine, [.. BuildArgs($"--cpuset-cpus={storeCpuset}")], TimeSpan.FromMinutes(2))).Trim();
        }
        catch (InvalidOperationException ex) when (ex.Message.Contains("cpuset", StringComparison.OrdinalIgnoreCase))
        {
            try
            {
                await ExecCaptureAsync(containerEngine, ["rm", "-f", "-v", containerName], TimeSpan.FromSeconds(15));
            }
            catch (InvalidOperationException)
            {
            }

            int cpuCount = CountCpus(storeCpuset);
            string cid = (await ExecCaptureAsync(containerEngine, [.. BuildArgs(string.Create(CultureInfo.InvariantCulture, $"--cpus={cpuCount}"))], TimeSpan.FromMinutes(2))).Trim();
            try
            {
                string pid = (await ExecCaptureAsync(containerEngine, ["inspect", "--format", "{{.State.Pid}}", cid], TimeSpan.FromSeconds(10))).Trim();
                await ExecCaptureAsync("taskset", ["-pc", storeCpuset, pid], TimeSpan.FromSeconds(10));
                try
                {
                    await ExecCaptureAsync("taskset", ["-apc", storeCpuset, pid], TimeSpan.FromSeconds(10));
                }
                catch (InvalidOperationException)
                {
                }
            }
            catch
            {
                try
                {
                    await ExecCaptureAsync(containerEngine, ["rm", "-f", "-v", cid], TimeSpan.FromSeconds(15));
                }
                catch (InvalidOperationException)
                {
                }

                throw;
            }

            return cid;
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
        double ServerCpuMs,
        long WorkerCpuNs);
}
