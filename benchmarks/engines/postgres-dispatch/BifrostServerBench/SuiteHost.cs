// =============================================================================
// <copyright file="SuiteHost.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography.X509Certificates;

using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Server;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Console;
using Npgsql;
using PostgresDispatchBench;

namespace BifrostServerBench;

/// <summary>One Bifrost.Server host with the limits of the profile.</summary>
internal sealed class SuiteHost
{
    private readonly WebApplication _app;

    private SuiteHost(WebApplication app) => _app = app;

    /// <summary>All connections of the server, <c>contract.worker_db_connections</c> of them.</summary>
    public NpgsqlDataSource Pool => _app.Services.GetRequiredService<NpgsqlDataSource>();

    public BifrostServerOptions Options => _app.Services.GetRequiredService<BifrostServerOptions>();

    public AllocationLimits Limits => _app.Services.GetRequiredKeyedService<PostgresWorkDispatcher>(Options.DefaultPool).Limits;

    public string Environment => _app.Environment.EnvironmentName;

    /// <summary>
    /// Starts the server with the limits of the profile. With keys it is a production server: it signs, it calls only its worker, and it
    /// serves one tenant or uses mutual TLS.
    /// </summary>
    public static async Task<SuiteHost> StartAsync(BenchProfile profile, SuiteServerSettings settings)
    {
        SuiteKeys? keys = settings.Keys;
        WebApplicationBuilder builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = keys is null ? Environments.Development : Environments.Production });
        builder.Logging.ClearProviders();
        if (System.Environment.GetEnvironmentVariable("BIFROST_BENCH_SERVER_LOG") == "1")
        {
            builder.Logging.AddSimpleConsole().SetMinimumLevel(LogLevel.Warning);
            builder.Services.Configure<ConsoleLoggerOptions>(static console => console.LogToStandardErrorThreshold = LogLevel.Trace);
        }

        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Limits.Http2.MaxStreamsPerConnection = profile.Int("contract.http2_max_streams");
            kestrel.Listen(IPAddress.Loopback, settings.Port, listen => listen.Protocols = HttpProtocols.Http2);
            if (keys?.Tls is { } tls)
            {
                kestrel.Listen(IPAddress.Loopback, settings.CallbackPort, listen =>
                {
                    listen.Protocols = HttpProtocols.Http2;
                    using X509Certificate2 peer = tls.LoadWorker();
                    SuiteTls.Listen(listen, tls.LoadServer(), peer);
                });
            }
        });
        builder.Services.AddAuthentication(Program.PortableAuthScheme)
            .AddScheme<AuthenticationSchemeOptions, Program.PortableBearerHandler>(Program.PortableAuthScheme, static _ => { });
        builder.Services.AddAuthorization(static authorization => authorization.AddPolicy(SuiteClient.PublishGrant, static policy => policy.RequireClaim("grant", SuiteClient.PublishGrant)));
        int capacity = profile.Int("contract.max_executing_handlers");
        builder.Services.AddBifrostServer(settings.Database, options =>
        {
            options.TenantClaimType = "bifrost:tenant";
            options.ProgramAuthorizationPolicy = SuiteClient.PublishGrant;
            options.DefaultPoolCapacity = capacity;
            options.StepLeaseDuration = TimeSpan.FromSeconds(settings.LeaseS);
            options.CellId = settings.Name;
            options.DomainId = settings.Domain;
            if (keys is null)
            {
                options.UseInsecureDevelopmentDefaults();
            }
            else
            {
                Protect(options, settings.Worker, keys);
            }

            if (settings.Peer is not { } peer)
            {
                return;
            }

            options.R14RelayPollInterval = TimeSpan.FromMilliseconds(settings.RelayPollMs);
            options.PeerCellEndpoints[peer.Name] = peer.Server;
            if (peer.Domain != settings.Domain)
            {
                options.PeerDomainEndpoints[peer.Domain] = peer.Server;
            }
        });
        if (settings.PerTenant is { } perTenant)
        {
            LimitTenants(builder.Services, new AllocationLimits { Pool = capacity, PerTenant = perTenant, FirstInFirstOut = true }, TimeSpan.FromSeconds(settings.LeaseS));
        }

        WebApplication app = builder.Build();
        if (settings.Peer is not null)
        {
            app.UseExceptionHandler(static faults => faults.Run(NameFaultAsync));
        }

        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostServer();
        await app.StartAsync();
        return new SuiteHost(app);
    }

    /// <summary>
    /// Answers a fault with the name of its type. Outside Development the answer has no text, and the client of the cutover must see that
    /// the fence of the bucket refused its start. The server gives no other status than 500 for that.
    /// </summary>
    private static Task NameFaultAsync(HttpContext http) => http.Response.WriteAsync(http.Features.Get<IExceptionHandlerFeature>()!.Error.GetType().Name);

    /// <summary>The settings that the server guide asks for outside Development.</summary>
    private static void Protect(BifrostServerOptions options, Uri worker, SuiteKeys keys)
    {
        options.LeaseSigningKey = keys.Lease;
        options.EscrowAuthKey = keys.Escrow;
        options.HandlerTransportSigningKey = keys.Transport;
        options.HandlerTransportSigningKeyId = SuiteKeys.TransportId;
        options.AllowedHandlerAddresses.Add(worker.GetLeftPart(UriPartial.Authority));
        if (keys.Tls is not { } tls)
        {
            options.SingleTenant = SuiteClient.Tenant;
            return;
        }

        X509Certificate2 trusted = tls.LoadWorker();
        options.HandlerClientCertificate = tls.LoadServer();
        options.HandlerTrustedRootCertificates.Add(trusted);
        options.RequireHandlerClientCertificate = true;
        options.AllowedHandlerCertificateThumbprints.Add(trusted.Thumbprint);
    }

    /// <summary>
    /// Gives the default pool a limit for each tenant. No option of the server sets it, so the driver replaces the dispatcher
    /// of the pool. All other settings are the ones that the server gives to it.
    /// </summary>
    private static void LimitTenants(IServiceCollection services, AllocationLimits limits, TimeSpan lease)
    {
        services.Remove(services.Single(service => service.ServiceType == typeof(PostgresWorkDispatcher) && Equals(service.ServiceKey, "default")));
        services.AddKeyedSingleton("default", (provider, _) =>
        {
            ServerWorkflowRuntime? runtime = null;
            return ServerWorkflowRuntime.CreateCommittedPoolDispatcher(
                provider.GetRequiredService<NpgsqlDataSource>(),
                "default",
                limits,
                (grant, cancellationToken) => (runtime ??= provider.GetRequiredService<ServerWorkflowRuntime>()).ExecuteDispatchedGrantAsync(grant, cancellationToken),
                new PostgresWorkDispatcherOptions
                {
                    WorkerCount = limits.Pool,
                    PrefetchPerWorker = 1,
                    LeaseDuration = lease,
                    WakeNotifier = provider.GetRequiredService<IPoolWakeNotifier>(),
                    Drain = provider.GetService<DurableWorkerDrain>(),
                });
        });
    }
}

/// <summary>The answer of the server to one call.</summary>
internal readonly record struct SuiteAnswer(HttpStatusCode Status, string Body, Uri? Location);

/// <summary>
/// The HTTP/2 clients of one server. All calls use the public routes. An HTTP/2 connection carries many calls, so a limit on the
/// connections would not limit the calls. At most <c>contract.producers</c> calls are open at the same time, as with the clients
/// of an engine that use one connection for each call. The other calls wait without a time limit.
/// </summary>
/// <param name="server">The address of the server.</param>
/// <param name="profile">The profile, whose cell timeout is the limit of one open call.</param>
/// <param name="connections">The limit of the open calls. The clients of two cells share one.</param>
internal sealed class SuiteClient(Uri server, BenchProfile profile, SuiteClients connections) : IDisposable
{
    public const string Deployment = "bench-suite-worker";
    public const string Tenant = "bench";
    public const string PublishGrant = "bench.publish";

    /// <summary>A part of the refusal that asks the client for the same signal again.</summary>
    public const string Busy = "Send it again";

    private readonly HttpClient _http = new(new SocketsHttpHandler
    {
        EnableMultipleHttp2Connections = true,
        AllowAutoRedirect = false,
        PooledConnectionIdleTimeout = Timeout.InfiniteTimeSpan,
    })
    {
        BaseAddress = server,
        Timeout = TimeSpan.FromSeconds(profile.Number("session.cell_timeout_s")),
        DefaultRequestVersion = HttpVersion.Version20,
        DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
    };

    /// <summary>Publishes the program for a tenant, makes it live, and registers the worker that serves its jobs.</summary>
    public async Task DeployAsync(string tenant, SuiteProgram program, Uri worker)
    {
        await ExpectAsync(tenant, "deployments", new ServerRegisterDeploymentRequest { DeploymentId = Deployment, BaseUri = worker });
        await ExpectAsync(tenant, "programs:publish", new ProgramPublishRequestV1 { Format = 4, Digest = program.Service.Digest, Document = program.Service.PortableJson });
        await ExpectAsync(tenant, "programs:activate", new ProgramActivateRequestV1 { ServiceSchema = "bench", ServiceKey = program.Service.Graph.ServiceKey, Digest = program.Service.Digest });
    }

    public Task StartRunAsync(string tenant, SuiteProgram program, string scope, SuiteState state) => ExpectAsync(tenant, "workflows:start", StartRequest(program, scope, state));

    public static ServerWorkflowStartRequest StartRequest(SuiteProgram program, string scope, SuiteState state) => new()
    {
        WorkflowName = program.Workflow,
        WorkflowVersion = 1,
        Scope = scope,
        InitialState = Program.MakeStateEnvelope(SuiteWorker.ToJson(state), SuiteProgram.Schema),
    };

    /// <summary>
    /// Sends the signal of a run until the server takes it, and returns how often it was sent again. The server refuses a
    /// signal while another transaction holds the run. Any other refusal throws.
    /// </summary>
    public async Task<int> SignalAsync(SuiteProgram program, string scope, long value, int pollMs)
    {
        for (int resends = 0; ; resends++)
        {
            (HttpStatusCode status, string body, _) = await PostAsync(Tenant, "workflows:signal", new ServerWorkflowSignalRequest
            {
                WorkflowName = program.Workflow,
                WorkflowVersion = 1,
                Scope = scope,
                SignalName = SuiteProgram.Signal,
                DeduplicationId = scope,
                Payload = new { value },
            });
            if (status == HttpStatusCode.OK)
            {
                return resends;
            }

            if (status != HttpStatusCode.Conflict || !body.Contains(Busy, StringComparison.Ordinal))
            {
                throw new InvalidOperationException($"The signal of {scope} was refused with {(int)status}: {body}");
            }

            await Task.Delay(pollMs);
        }
    }

    public Task ApproveAsync(Guid approval, Guid decision, string approver) => ExpectAsync(
        Tenant, $"approvals/{approval:D}/decisions", new ApprovalDecisionRequestV1 { DecisionId = decision.ToString("D"), Outcome = ApprovalOutcomeV1.Approved }, approver);

    /// <summary>Sends one call and returns the answer, also a refusal.</summary>
    public Task<SuiteAnswer> PostAsync<T>(string tenant, string route, T body, string actor = "client", params (string Name, string Value)[] headers) =>
        connections.CallAsync(() => SendAsync(tenant, route, body, actor, headers));

    private readonly System.Collections.Concurrent.ConcurrentDictionary<(string Tenant, string Actor), AuthenticationHeaderValue> _authHeaders = new();

    public void Dispose() => _http.Dispose();

    private AuthenticationHeaderValue AuthHeader(string tenant, string actor) =>
        _authHeaders.GetOrAdd((tenant, actor), static key => new AuthenticationHeaderValue("Bearer", $"{key.Tenant}|{key.Actor}|{PublishGrant},{SuiteProgram.Grant}"));

    private async Task<SuiteAnswer> SendAsync<T>(string tenant, string route, T body, string actor, (string Name, string Value)[] headers)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/" + route)
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = Program.JsonContent(body),
        };
        request.Headers.Authorization = AuthHeader(tenant, actor);
        foreach ((string name, string value) in headers)
        {
            request.Headers.Add(name, value);
        }

        using HttpResponseMessage response = await _http.SendAsync(request);
        return new SuiteAnswer(response.StatusCode, await response.Content.ReadAsStringAsync(), response.Headers.Location);
    }

    private Task ExpectAsync<T>(string tenant, string route, T body, string actor = "client") =>
        connections.CallAsync(async () =>
        {
            using var request = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/" + route)
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                Content = Program.JsonContent(body),
            };
            request.Headers.Authorization = AuthHeader(tenant, actor);
            using HttpResponseMessage response = await _http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead);
            int status = (int)response.StatusCode;
            if (status is >= 200 and <= 299)
            {
                return true;
            }

            string answer = await response.Content.ReadAsStringAsync();
            throw new InvalidOperationException($"{route} was refused with {status}: {answer}");
        });
}
