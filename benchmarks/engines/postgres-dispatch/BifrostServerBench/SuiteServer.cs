// =============================================================================
// <copyright file="SuiteServer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;

using Bifrost.Server.Sdk;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using Npgsql;
using PostgresDispatchBench;

namespace BifrostServerBench;

/// <summary>
/// The secrets of one cell, which its servers and workers share. The escrow key is explicit, because a key that the server derives from
/// the lease key is not known to a client.
/// </summary>
/// <param name="Lease">The key that signs the lease tokens.</param>
/// <param name="Escrow">The key of the capacity transfers between two cells.</param>
/// <param name="Transport">The key that signs each dispatch and each callback.</param>
/// <param name="Tls">The certificates of a cell with more than one tenant, or null.</param>
internal sealed record SuiteKeys(byte[] Lease, byte[] Escrow, byte[] Transport, SuiteTls? Tls)
{
    public const string TransportId = "bench-1";

    /// <summary>Makes the keys of a cell. The server refuses to serve more than one tenant without mutual TLS.</summary>
    public static SuiteKeys Create(bool manyTenants) => new(
        RandomNumberGenerator.GetBytes(32), RandomNumberGenerator.GetBytes(32), RandomNumberGenerator.GetBytes(32), manyTenants ? SuiteTls.Create() : null);
}

/// <summary>The certificates of the worker and of the server, each with its private key. Each side accepts only the certificate of the other one.</summary>
internal sealed record SuiteTls(byte[] Worker, byte[] Server)
{
    public X509Certificate2 LoadWorker() => X509CertificateLoader.LoadPkcs12(Worker, password: null);

    public X509Certificate2 LoadServer() => X509CertificateLoader.LoadPkcs12(Server, password: null);

    public static SuiteTls Create() => new(Program.CreateLoopbackPkcs12("CN=bench-worker"), Program.CreateLoopbackPkcs12("CN=bench-server"));

    /// <summary>
    /// Makes a listener present <paramref name="mine"/> and accept only a client with the certificate <paramref name="peer"/>.
    /// The listener keeps <paramref name="mine"/> until the process ends. It reads <paramref name="peer"/> only during this call.
    /// </summary>
    public static void Listen(ListenOptions listen, X509Certificate2 mine, X509Certificate2 peer)
    {
        string accepted = peer.Thumbprint;
        listen.UseHttps(new HttpsConnectionAdapterOptions
        {
            ServerCertificate = mine,
            ClientCertificateMode = ClientCertificateMode.RequireCertificate,
            ClientCertificateValidation = (certificate, _, _) => certificate.Thumbprint == accepted,
        });
    }

    /// <summary>A client that presents <paramref name="mine"/>, if there is one, and trusts only the certificate <paramref name="peer"/>.</summary>
    public static SocketsHttpHandler Dial(X509Certificate2? mine, X509Certificate2 peer)
    {
        var trust = new X509ChainPolicy { TrustMode = X509ChainTrustMode.CustomRootTrust, RevocationMode = X509RevocationMode.NoCheck };
        trust.CustomTrustStore.Add(peer);
        var handler = new SocketsHttpHandler { AllowAutoRedirect = false, EnableMultipleHttp2Connections = true };
        (handler.SslOptions.CertificateChainPolicy, handler.SslOptions.ClientCertificates) = (trust, mine is null ? [] : [mine]);
        return handler;
    }
}

/// <summary>The other cell of a multi-cell arm.</summary>
internal sealed record SuitePeer(string Name, string Domain, Uri Server);

/// <summary>What a server process gets. Without <paramref name="Keys"/> the server runs in the Development mode, and nothing is signed.</summary>
/// <param name="Database">The connection string of the server.</param>
/// <param name="Harness">The connection string of the durability check.</param>
/// <param name="LeaseS">The step lease.</param>
/// <param name="Port">The port of the clients and of the other cell.</param>
/// <param name="Worker">The address of the worker. The server calls no other one.</param>
/// <param name="Keys">The secrets of the cell.</param>
internal sealed record SuiteServerSettings(string Database, string Harness, double LeaseS, int Port, Uri Worker, SuiteKeys? Keys)
{
    /// <summary>The port of the callbacks of the worker when there is mutual TLS. The clients of the harness have no certificate.</summary>
    public int CallbackPort { get; init; }

    /// <summary>The limit of the handlers of one tenant, or null.</summary>
    public int? PerTenant { get; init; }

    public string Name { get; init; } = "cell";

    public string Domain { get; init; } = "domain";

    public SuitePeer? Peer { get; init; }

    public int RelayPollMs { get; init; }

    /// <summary>
    /// Whether the server opens all its connections before it says that it is ready. A server that starts again after a crash does not,
    /// because the clock runs.
    /// </summary>
    public bool FillPool { get; init; } = true;

    public Uri Clients => new($"http://127.0.0.1:{Port}/");

    /// <summary>Where the worker sends its callbacks.</summary>
    public Uri Callbacks => Keys?.Tls is null ? Clients : new($"https://127.0.0.1:{CallbackPort}/");
}

/// <summary>
/// What a server says when it is ready: the limits that it applies, its environment, the CPUs that it can use, its garbage collector mode and
/// the connections that it opened, or 0.
/// </summary>
internal sealed record SuiteServerReady(int Pool, double LeaseS, string Environment, int Pid, string Cpus, int Processors, string GcMode, int Connections);

/// <summary>The process of one Bifrost.Server. It runs on the store CPUs, because a deployment runs it outside the worker.</summary>
internal sealed class SuiteServer : IDisposable
{
    private readonly SuiteProcess _process;

    private SuiteServer(SuiteProcess process, SuiteServerSettings settings) =>
        (_process, Settings, Ready) = (process, settings, process.Ready.Deserialize<SuiteServerReady>()!);

    public SuiteServerSettings Settings { get; }

    public SuiteServerReady Ready { get; }

    public SuiteProcess Process => _process;

    /// <summary>What a probe says about the place of the server.</summary>
    public string Place => $"The server is a process of its own ({Ready.Pid}) in the environment {Ready.Environment}. Its affinity is the store CPUs {Ready.Cpus}, "
        + $"it sees {Ready.Processors} processors, and the driver with the load generator has the CPUs {AllowedCpus()}. "
        + $"It uses the {Ready.GcMode} garbage collector and opened {Ready.Connections} connections before it was ready. "
        + $"Its peak resident memory until the drain was {_process.PeakMemoryMb()} MB, which the memory limit of the store does not cover.";

    /// <summary>Starts the server on the store CPUs. A server with another affinity, processor count or lease fails the cell.</summary>
    public static async Task<SuiteServer> StartAsync(SuiteSettings store, SuiteServerSettings settings)
    {
        string cpus = store.Text("store_cpus");
        int[] want = [.. CpuSet(cpus)];
        var server = new SuiteServer(await SuiteProcess.StartAsync(SuiteServerProcess.Command, settings, (cpus, want.Length)), settings);
        try
        {
            SuiteCensus.Same("CPUs of the server process", want, CpuSet(server.Ready.Cpus));
            SuiteRuntime.CheckGcMode("The server", server.Ready.GcMode, server.Ready.Processors);
            SuiteCensus.Equal("connections of the server", settings.FillPool ? new NpgsqlConnectionStringBuilder(settings.Database).MaxPoolSize : 0, server.Ready.Connections);
            SuiteCensus.Equal("processors that the server sees", want.Length, server.Ready.Processors);
            SuiteCensus.Equal("lease of the server in ms", (long)(1000 * settings.LeaseS), (long)(1000 * server.Ready.LeaseS));
            return server;
        }
        catch
        {
            server.Dispose();
            throw;
        }
    }

    public long CpuNs() => _process.CpuNs();

    /// <summary>A commit waits for the disk in the sessions of the server, and no statement of the server turned that off.</summary>
    public async Task CheckSettingsAsync()
    {
        if ((await _process.AskAsync(SuiteServerProcess.Settings)).GetString() is { Length: > 0 } broken)
        {
            throw new InvalidOperationException(broken);
        }
    }

    /// <summary>Asks the server process to flush pending PostgreSQL backend statistics across its connection pool.</summary>
    public async Task FlushPoolAsync() => _ = await _process.AskAsync(SuiteServerProcess.Flush);

    /// <summary>
    /// Sends one dispatch to the worker and one callback to the server, each without a signature, with the signature of another key and with the
    /// right one. Only the last one gets past the check, and then its broken body is refused with 400. Without keys the first one is.
    /// </summary>
    /// <returns>What the check proves, for the evidence of a probe.</returns>
    public async Task<string> CheckSignaturesAsync()
    {
        SuiteKeys? keys = Settings.Keys;
        (string, int)[] want = keys is null ? [("none", 400)] : [("none", 401), ("another key", 401), ("the key of the cell", 400)];
        using X509Certificate2? worker = keys?.Tls?.LoadWorker();
        using X509Certificate2? server = keys?.Tls?.LoadServer();
        foreach ((string what, Uri target, X509Certificate2? mine, X509Certificate2? peer) in ((string, Uri, X509Certificate2?, X509Certificate2?)[])[
            ("dispatch", new Uri(Settings.Worker, "/bifrost/v1/steps:execute"), server, worker), ("callback", new Uri(Settings.Callbacks, "/bifrost/v1/memos:write"), worker, server)])
        {
            List<(string, int)> answers = [];
            foreach ((string signature, byte[]? key) in ((string, byte[]?)[])[("none", null), ("another key", keys?.Lease), ("the key of the cell", keys?.Transport)])
            {
                if (keys is null && (key is not null || answers.Count > 0))
                {
                    continue;
                }

                answers.Add((signature, await StatusAsync(target, mine, peer, key)));
            }

            SuiteCensus.Same($"answers to a {what} by its signature", want, answers);
            if (keys?.Tls is not null && peer is not null && await IsServedAsync(target, peer))
            {
                throw new InvalidOperationException($"A {what} without a client certificate got an answer.");
            }
        }

        if (keys is null)
        {
            return "Nothing is signed: the worker and the server read a request without a signature.";
        }

        string tlsClause = keys.Tls is null ? string.Empty : " A connection without the certificate of the other side was refused.";
        return "The worker refused a dispatch, and the server a callback, without a signature and with the signature of another key (401), and read the same request with the right one."
            + tlsClause;
    }

    /// <summary>Ends the server and writes its peak memory to the log of the cell.</summary>
    public void Dispose()
    {
        _process.Kill();
        Console.Error.WriteLine($"{Settings.Name}: peak resident memory of Bifrost.Server {_process.PeakMemoryMb()} MB");
        _process.Dispose();
    }

    /// <summary>The CPUs of this process, as the kernel lists them.</summary>
    public static string AllowedCpus()
    {
        const string Name = "Cpus_allowed_list:";
        return File.ReadLines("/proc/self/status").Single(line => line.StartsWith(Name, StringComparison.Ordinal))[Name.Length..].Trim();
    }

    /// <summary>Finds ports below the range for outgoing connections, so that none of those takes the port of a dead process.</summary>
    public static int[] FreePorts(int count)
    {
        return [.. Enumerable.Range(0, int.MaxValue).Select(_ => RandomNumberGenerator.GetInt32(20_000, 32_000)).Where(IsFree).Distinct().Take(count)];

        static bool IsFree(int port)
        {
            using var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            try
            {
                socket.Bind(new IPEndPoint(IPAddress.Loopback, port));
                return true;
            }
            catch (SocketException)
            {
                return false;
            }
        }
    }

    /// <summary>The CPUs of a list such as <c>0,2-4</c>.</summary>
    private static IEnumerable<int> CpuSet(string list) => list.Split(',').Select(range => range.Split('-').Select(cpu => int.Parse(cpu, CultureInfo.InvariantCulture)).ToArray())
        .SelectMany(range => Enumerable.Range(range[0], range[^1] - range[0] + 1));

    private static async Task<int> StatusAsync(Uri target, X509Certificate2? mine, X509Certificate2? peer, byte[]? key)
    {
        HttpMessageHandler handler = peer is null ? new SocketsHttpHandler() : SuiteTls.Dial(mine, peer);
        using var client = new HttpClient(key is null ? handler : new BifrostTransportSigningHandler(handler, key) { SigningKeyId = SuiteKeys.TransportId });
        using var request = new HttpRequestMessage(HttpMethod.Post, target)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = new ByteArrayContent(Encoding.UTF8.GetBytes("{")) { Headers = { ContentType = new MediaTypeHeaderValue("application/json") } },
        };
        using HttpResponseMessage response = await client.SendAsync(request);
        return (int)response.StatusCode;
    }

    private static async Task<bool> IsServedAsync(Uri target, X509Certificate2 peer)
    {
        try
        {
            await StatusAsync(target, null, peer, null);
            return true;
        }
        catch (HttpRequestException)
        {
            return false;
        }
    }
}

/// <summary>A process with only Bifrost.Server.</summary>
internal static class SuiteServerProcess
{
    public const string Command = "suite-server";
    public const string Settings = "settings";
    public const string Flush = "flush";

    public static bool Matches(string[] args) => args is [Command];

    /// <summary>The server process itself. It does not stop its host at the end: when its input closes, the driver is gone or done with it.</summary>
    public static async Task<int> RunAsync()
    {
        string settingsLine = await Console.In.ReadLineAsync()
            ?? throw new InvalidOperationException("SuiteServerProcess expected settings JSON line on stdin.");
        SuiteServerSettings settings = JsonSerializer.Deserialize<SuiteServerSettings>(settingsLine)
            ?? throw new InvalidOperationException("SuiteServerProcess received null settings.");
        SuiteHost host = await SuiteHost.StartAsync(BenchProfile.FromEnvironment(), settings);
        int connections = settings.FillPool ? await SuitePool.FillAsync(host.Pool) : 0;
        Console.WriteLine(JsonSerializer.Serialize(new SuiteServerReady(
            host.Limits.Pool, host.Options.StepLeaseDuration.TotalSeconds, host.Environment, Environment.ProcessId, SuiteServer.AllowedCpus(), Environment.ProcessorCount,
            SuiteRuntime.GcMode, connections)));
        while (await Console.In.ReadLineAsync() is { } command)
        {
            if (command == Flush)
            {
                await SuiteCounters.FlushPoolAsync(host.Pool);
                Console.WriteLine("null");
                continue;
            }

            if (command != Settings)
            {
                break;
            }

            var barrier = new SuiteBarrier(settings.Harness);
            try
            {
                await barrier.SettingsAsync(host.Pool);
            }
            catch (InvalidOperationException) when (barrier.Broken is not null)
            {
            }

            Console.WriteLine(JsonSerializer.Serialize(barrier.Broken));
        }

        return 0;
    }
}
