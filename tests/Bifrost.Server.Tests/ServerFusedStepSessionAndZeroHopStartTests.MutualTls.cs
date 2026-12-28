// =============================================================================
// <copyright file="ServerFusedStepSessionAndZeroHopStartTests.MutualTls.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Bifrost.Server.Tests;

/// <summary>
/// Task 5.7: mutual TLS is the fast secured path (DR-12, Transport). A run over mutual TLS uses the same step session
/// streams as a run over plain HTTP/2 on the present step executor.
/// </summary>
public sealed partial class ServerFusedStepSessionAndZeroHopStartTests
{
    /// <summary>
    /// The same three-step run goes once over plain HTTP/2 and once over mutual TLS: the worker requires the server's client
    /// certificate, and the server trusts the worker's private certificate through
    /// <see cref="BifrostServerOptions.HandlerTrustedRootCertificates"/>. Both runs open one session and continue it for
    /// two steps. The broken control configures the same mutual TLS the only way that existed before, through
    /// <see cref="BifrostServerOptions.HandlerHttpMessageHandlerFactory"/>; that run opens no session, so the comparison
    /// detects a transport that loses the streams.
    /// </summary>
    [Test]
    public async Task RunWithMutualTlsOpensAsManyStreamsAsRunWithout()
    {
        string baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is { Length: > 0 } configured
            ? configured
            : throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN: a database case that did not run is a failure.");

        using var workerTlsCertificate = CreateLoopbackCertificate("CN=localhost");
        using var serverClientCertificate = CreateLoopbackCertificate("CN=bifrost-server-client");

        var plain = await RunThreeStepsAsync(baseConn, "plain", workerTlsCertificate: null, serverClientCertificate, factoryTls: false);
        var mutual = await RunThreeStepsAsync(baseConn, "mtls", workerTlsCertificate, serverClientCertificate, factoryTls: false);
        var brokenControl = await RunThreeStepsAsync(baseConn, "mtls-factory", workerTlsCertificate, serverClientCertificate, factoryTls: true);

        await Assert.That(plain.CompletedSteps).IsEqualTo(3);
        await Assert.That(mutual.CompletedSteps).IsEqualTo(3);
        await Assert.That(plain.OpenedSessions).IsEqualTo(1);
        await Assert.That(mutual.OpenedSessions).IsEqualTo(plain.OpenedSessions);
        await Assert.That(mutual.ContinuedSessionSteps).IsEqualTo(plain.ContinuedSessionSteps);
        await Assert.That(mutual.ServerCertificatesSeen).IsGreaterThan(0);

        await Assert.That(brokenControl.CompletedSteps).IsEqualTo(3);
        await Assert.That(brokenControl.OpenedSessions).IsNotEqualTo(plain.OpenedSessions);
    }

    private static async Task<StreamCounts> RunThreeStepsAsync(
        string baseConn,
        string arm,
        X509Certificate2? workerTlsCertificate,
        X509Certificate2 serverClientCertificate,
        bool factoryTls)
    {
        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        int serverCertificatesSeen = 0;
        string serverThumbprint = serverClientCertificate.Thumbprint;
        Uri? workerOrigin = null;

        await using var server = await StartServerAfterWorkerAsync(db.ConnectionString, opts =>
        {
            opts.AllowedHandlerAddresses.Add(workerOrigin!.GetLeftPart(UriPartial.Authority));
            if (workerTlsCertificate is null)
            {
                return;
            }

            if (factoryTls)
            {
                opts.HandlerHttpMessageHandlerFactory = () =>
                {
                    return UpdateEnableMultipleHttp2Connections(serverClientCertificate);
                };
            }
            else
            {
                opts.HandlerClientCertificate = serverClientCertificate;
                opts.HandlerTrustedRootCertificates.Add(X509CertificateLoader.LoadCertificate(workerTlsCertificate.RawData));
            }
        }, beforeStart: async serverBaseUri =>
        {
            var started = await StartThreeStepWorkerAsync(
                $"{arm}-worker",
                serverBaseUri,
                enableFusedSession: true,
                registerStartDescriptor: true,
                configureListen: workerTlsCertificate is null
                    ? null
                    : listen => listen.UseHttps(new HttpsConnectionAdapterOptions
                    {
                        ServerCertificate = workerTlsCertificate,
                        ClientCertificateMode = ClientCertificateMode.RequireCertificate,
                        ClientCertificateValidation = (certificate, _, _) =>
                        {
                            Interlocked.Increment(ref serverCertificatesSeen);
                            return string.Equals(certificate.Thumbprint, serverThumbprint, StringComparison.OrdinalIgnoreCase);
                        },
                    }),
                configureSdk: workerTlsCertificate is null
                    ? null
                    : sdk =>
                    {
                        sdk.RequireClientCertificate = true;
                        sdk.AllowedClientCertificateThumbprints.Add(serverThumbprint);
                    });
            workerOrigin = started.BaseUri;
            return started;
        });

        var worker = server.Companion!;
        using var client = CreateHttp2Client(server.Host.BaseUri, $"tenant-{arm}");
        await RegisterDeploymentAsync(client, $"dep-{arm}", worker.BaseUri);

        var executor = server.Host.App.Services.GetRequiredService<HttpStepExecutor>();
        var snapshot = await StartAndAttachAsync(client, $"run-{arm}", schemaVersion: 1);
        await Assert.That(snapshot.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        return new StreamCounts(
            ReadCompletedSteps(snapshot.State),
            executor.OpenedSessionCount,
            executor.ContinuedSessionStepCount,
            Volatile.Read(ref serverCertificatesSeen));

        static HttpMessageHandler UpdateEnableMultipleHttp2Connections(X509Certificate2 serverClientCertificate)
        {
            var sockets = new SocketsHttpHandler { EnableMultipleHttp2Connections = true };
            sockets.SslOptions.ClientCertificates = [serverClientCertificate];
            sockets.SslOptions.RemoteCertificateValidationCallback = static (_, _, _, _) => true;
            return sockets;
        }
    }

    /// <summary>
    /// Starts the worker first, on a server address reserved in advance, so that the server's worker allowlist can name
    /// the worker's origin before the server builds its worker clients.
    /// </summary>
    private static async Task<ServerWithCompanion> StartServerAfterWorkerAsync(
        string connectionString,
        Action<BifrostServerOptions> configure,
        Func<Uri, Task<RunningApp>> beforeStart)
    {
        var reservation = new TcpListener(IPAddress.Loopback, 0);
        reservation.Start();
        int port = ((IPEndPoint)reservation.LocalEndpoint).Port;
        reservation.Stop();
        var serverBaseUri = new Uri($"http://127.0.0.1:{port}");
        RunningApp companion = await beforeStart(serverBaseUri);
        try
        {
            RunningApp host = await StartServerHostOnPortAsync(connectionString, port, configure);
            return new ServerWithCompanion(host, companion);
        }
        catch
        {
            await companion.DisposeAsync();
            throw;
        }
    }

    private static async Task<RunningApp> StartServerHostOnPortAsync(
        string connectionString,
        int port,
        Action<BifrostServerOptions> configure)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, port, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultPoolCapacity = 32;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
            configure(opts);
        });
        var app = builder.Build();
        try
        {
            app.MapBifrostServer();
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
            return new RunningApp(app, new Uri(app.Urls.First()));
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }

    private static X509Certificate2 CreateLoopbackCertificate(string subject)
    {
        using var rsa = RSA.Create(2048);
        var request = new CertificateRequest(subject, rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, false));
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
            [new Oid("1.3.6.1.5.5.7.3.1"), new Oid("1.3.6.1.5.5.7.3.2")],
            false));
        var names = new SubjectAlternativeNameBuilder();
        names.AddIpAddress(IPAddress.Loopback);
        names.AddDnsName("localhost");
        request.CertificateExtensions.Add(names.Build());
        var now = DateTimeOffset.UtcNow;
        using var ephemeral = request.CreateSelfSigned(now.AddMinutes(-5), now.AddHours(2));
        return X509CertificateLoader.LoadPkcs12(ephemeral.Export(X509ContentType.Pfx), password: null);
    }

    private sealed record StreamCounts(int CompletedSteps, long OpenedSessions, long ContinuedSessionSteps, int ServerCertificatesSeen);

    private sealed record ServerWithCompanion(RunningApp Host, RunningApp? Companion) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            try
            {
                await this.Host.DisposeAsync();
            }
            finally
            {
                if (this.Companion is not null)
                {
                    await this.Companion.DisposeAsync();
                }
            }
        }
    }
}
