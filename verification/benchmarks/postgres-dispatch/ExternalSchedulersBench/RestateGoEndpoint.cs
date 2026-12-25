using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;

namespace ExternalSchedulersBench;

/// <summary>The handler-side gates a Restate cell waits on, served in-process or by the official Go SDK endpoint.</summary>
internal interface IRestateGates
{
    Task ResetAsync(int expectedJobs, int expectedHolds);

    Task WaitHoldsEnteredAsync(CancellationToken ct);

    Task ReleaseHoldsAsync();

    Task WaitJobsCompletedAsync(CancellationToken ct);

    Task<(double HandlerSeconds, double FirstToLastSeconds)> ReadHandlerSpanAsync(long startTick, double fallback);
}

/// <summary>Gates for the community .NET SDK endpoint, which runs in this process.</summary>
internal sealed class InProcessRestateGates : IRestateGates
{
    public static readonly InProcessRestateGates Instance = new();

    public Task ResetAsync(int expectedJobs, int expectedHolds)
    {
        RestateGates.Reset(expectedJobs, expectedHolds);
        return Task.CompletedTask;
    }

    public Task WaitHoldsEnteredAsync(CancellationToken ct) => RestateGates.WaitHoldsEnteredAsync(ct);

    public Task ReleaseHoldsAsync()
    {
        RestateGates.ReleaseHolds();
        return Task.CompletedTask;
    }

    public Task WaitJobsCompletedAsync(CancellationToken ct) => RestateGates.WaitJobsCompletedAsync(ct);

    public Task<(double HandlerSeconds, double FirstToLastSeconds)> ReadHandlerSpanAsync(long startTick, double fallback)
    {
        double handler = RestateGates.HandlerSecondsFrom(startTick, fallback);
        return Task.FromResult((handler, RestateGates.FirstToLastHandlerSeconds(handler)));
    }
}

/// <summary>
/// Runs the official Go SDK endpoint (RestateGoBench) as a child process pinned like this one, and drives its
/// control listener. Handler times come back as Unix nanoseconds and are mapped onto this process's stopwatch.
/// </summary>
internal sealed class RestateGoEndpoint : IRestateGates, IAsyncDisposable
{
    private readonly Process process;
    private readonly HttpClient control;
    private long steadyStateLogBytes;
    private int trackingLogs;

    private RestateGoEndpoint(Process process, int servicePort, int controlPort)
    {
        this.process = process;
        this.ServicePort = servicePort;
        this.control = new HttpClient
        {
            BaseAddress = new Uri(string.Create(CultureInfo.InvariantCulture, $"http://127.0.0.1:{controlPort}/")),
            Timeout = Timeout.InfiniteTimeSpan,
        };
    }

    public int ServicePort { get; }

    /// <summary>Total bytes emitted by restategobench on stdout/stderr during steady-state execution.</summary>
    public long SteadyStateLogBytes => Volatile.Read(ref this.steadyStateLogBytes);

    /// <summary>The running endpoint's process ID, so worker CPU can include the SDK endpoint as well as the driver.</summary>
    public static int? ActiveProcessId { get; private set; }

    public static async Task<RestateGoEndpoint> StartAsync(int http2MaxStreams)
    {
        string binary = Environment.GetEnvironmentVariable("RESTATE_GO_BENCH_BIN")
            ?? throw new InvalidOperationException("RESTATE_GO_BENCH_BIN must point at the restategobench binary.");
        int servicePort = FreePort();
        int controlPort = FreePort();
        var psi = new ProcessStartInfo(binary)
        {
            UseShellExecute = false,
            RedirectStandardError = true,
            RedirectStandardOutput = true,
        };
        psi.ArgumentList.Add(servicePort.ToString(CultureInfo.InvariantCulture));
        psi.ArgumentList.Add(controlPort.ToString(CultureInfo.InvariantCulture));
        psi.Environment["GOMAXPROCS"] = Environment.GetEnvironmentVariable("DOTNET_PROCESSOR_COUNT") ?? "4";
        psi.Environment["BENCH_HTTP2_MAX_STREAMS"] = http2MaxStreams.ToString(CultureInfo.InvariantCulture);
        var process = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start restategobench.");
        var endpoint = new RestateGoEndpoint(process, servicePort, controlPort);
        process.ErrorDataReceived += (_, e) => endpoint.CountLogLine(e.Data);
        process.OutputDataReceived += (_, e) => endpoint.CountLogLine(e.Data);
        process.BeginErrorReadLine();
        process.BeginOutputReadLine();
        ActiveProcessId = process.Id;
        await endpoint.WaitReadyAsync(TimeSpan.FromSeconds(30));
        endpoint.ResetSteadyStateLogCounter();
        return endpoint;
    }

    public void ResetSteadyStateLogCounter()
    {
        Volatile.Write(ref this.steadyStateLogBytes, 0);
        Volatile.Write(ref this.trackingLogs, 1);
    }

    public async Task<string> ReadPreflightJsonAsync(CancellationToken ct = default)
    {
        using var resp = await this.control.GetAsync("preflight", ct);
        resp.EnsureSuccessStatusCode();
        return await resp.Content.ReadAsStringAsync(ct);
    }

    public async Task ResetSuiteBAsync(CancellationToken ct = default)
    {
        using var resp = await this.control.PostAsync("suite-b-reset", null, ct);
        resp.EnsureSuccessStatusCode();
    }

    public async Task<string> ReadSuiteBStatsJsonAsync(CancellationToken ct = default)
    {
        using var resp = await this.control.GetAsync("suite-b-stats", ct);
        resp.EnsureSuccessStatusCode();
        return await resp.Content.ReadAsStringAsync(ct);
    }

    public async Task MarkSuiteBSentAsync(string awakeableId, CancellationToken ct = default)
    {
        using var resp = await this.control.PostAsync($"suite-b-mark-sent?id={Uri.EscapeDataString(awakeableId)}", null, ct);
        resp.EnsureSuccessStatusCode();
    }

    private void CountLogLine(string? line)
    {
        if (line is not null && Volatile.Read(ref this.trackingLogs) == 1)
        {
            Interlocked.Add(ref this.steadyStateLogBytes, line.Length + 1);
        }
    }

    public async Task ResetAsync(int expectedJobs, int expectedHolds)
    {
        using var resp = await this.control.PostAsync(
            string.Create(CultureInfo.InvariantCulture, $"reset?jobs={expectedJobs}&holds={expectedHolds}"),
            content: null);
        resp.EnsureSuccessStatusCode();
    }

    public async Task WaitHoldsEnteredAsync(CancellationToken ct)
    {
        using var resp = await this.control.GetAsync("wait-holds", ct);
        resp.EnsureSuccessStatusCode();
    }

    public async Task ReleaseHoldsAsync()
    {
        using var resp = await this.control.PostAsync("release", content: null);
        resp.EnsureSuccessStatusCode();
    }

    public async Task WaitJobsCompletedAsync(CancellationToken ct)
    {
        using var resp = await this.control.GetAsync("wait-jobs", ct);
        resp.EnsureSuccessStatusCode();
    }

    public async Task<(double HandlerSeconds, double FirstToLastSeconds)> ReadHandlerSpanAsync(long startTick, double fallback)
    {
        long nowNs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() * 1_000_000L;
        long startNs = nowNs - (long)(Stopwatch.GetElapsedTime(startTick).TotalMilliseconds * 1_000_000.0);
        string[] times = (await this.control.GetStringAsync("times")).Split(',');
        long first = long.Parse(times[0], CultureInfo.InvariantCulture);
        long done = long.Parse(times[1], CultureInfo.InvariantCulture);
        double handler = done > startNs ? (done - startNs) / 1e9 : fallback;
        double firstToLast = first > 0 && done > first ? (done - first) / 1e9 : handler;
        return (handler, firstToLast);
    }

    public async ValueTask DisposeAsync()
    {
        ActiveProcessId = null;
        this.control.Dispose();
        if (!this.process.HasExited)
        {
            this.process.Kill(entireProcessTree: true);
            await this.process.WaitForExitAsync();
        }

        this.process.Dispose();
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private async Task WaitReadyAsync(TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        while (true)
        {
            try
            {
                using var resp = await this.control.GetAsync("times");
                if (resp.IsSuccessStatusCode)
                {
                    return;
                }
            }
            catch (HttpRequestException)
            {
            }

            if (this.process.HasExited || Stopwatch.GetElapsedTime(start) > timeout)
            {
                throw new InvalidOperationException("restategobench did not start.");
            }

            await Task.Delay(50);
        }
    }
}
