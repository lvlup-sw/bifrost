// =============================================================================
// <copyright file="ServerTransportAuthAndFencingTests.Transport.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Security.Cryptography;
using System.Text;
using Bifrost.Contracts.Generated;
using Bifrost.Server.Sdk;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Bifrost.Server.Tests;

/// <summary>
/// Task 5.7: the worker transport (DR-12, Transport). Worker addresses match an operator allowlist, redirects are off,
/// HMAC keys rotate by key id with an overlap, and outside Development the server needs mutual TLS or one named tenant.
/// </summary>
public sealed partial class ServerTransportAuthAndFencingTests
{
    private const string AllowedWorkerOrigin = "http://allowed-worker.test:8080";

    /// <summary>
    /// The server registers a deployment at an address outside the allowlist: it answers 400 and its worker handler sees no
    /// request. The same address with another port is refused too. A registration at the allowed origin reaches the handler
    /// once, so a guard that refused every address fails this test as well as a guard that allowed every address.
    /// </summary>
    [Test]
    public async Task AddressOutsideTheAllowlistIsRefusedWithNoNetworkCall()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequiredBaseConnection());
        int handlerRequests = 0;
        await using var server = await StartTransportServerAsync(db.ConnectionString, "Development", opts =>
        {
            opts.AllowedHandlerAddresses.Add(AllowedWorkerOrigin);
            opts.HandlerHttpMessageHandlerFactory = () => new CountingHandler(() => Interlocked.Increment(ref handlerRequests));
        });
        using var client = CreateHeaderTenantClient(server.BaseUri, "tenant-allowlist");

        using var refused = await RegisterAsync(client, "dep-refused", new Uri("http://refused-worker.test:8080"));
        await Assert.That(refused.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(await refused.Content.ReadAsStringAsync()).Contains("AllowedHandlerAddresses");
        await Assert.That(Volatile.Read(ref handlerRequests)).IsEqualTo(0);

        using var otherPort = await RegisterAsync(client, "dep-other-port", new Uri("http://allowed-worker.test:8081"));
        await Assert.That(otherPort.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(Volatile.Read(ref handlerRequests)).IsEqualTo(0);

        using var allowed = await RegisterAsync(client, "dep-allowed", new Uri(AllowedWorkerOrigin));
        await Assert.That(allowed.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(Volatile.Read(ref handlerRequests)).IsEqualTo(1);
    }

    /// <summary>
    /// A worker answers discovery with a redirect to another allowed address. The server does not follow it: the
    /// registration fails, the redirecting worker saw one request and the target saw none.
    /// </summary>
    [Test]
    public async Task RedirectFromAWorkerIsNotFollowed()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequiredBaseConnection());
        int targetHits = 0;
        int redirectorHits = 0;
        await using var target = await StartPlainAppAsync(app => app.MapGet("/bifrost/v1/discovery", () =>
        {
            Interlocked.Increment(ref targetHits);
            return Results.NotFound();
        }));
        await using var redirector = await StartPlainAppAsync(app => app.MapGet("/bifrost/v1/discovery", () =>
        {
            Interlocked.Increment(ref redirectorHits);
            return Results.Redirect(new Uri(target.BaseUri, "/bifrost/v1/discovery").ToString(), permanent: false, preserveMethod: true);
        }));
        await using var server = await StartTransportServerAsync(db.ConnectionString, "Development", opts =>
        {
            opts.AllowedHandlerAddresses.Add(target.BaseUri.GetLeftPart(UriPartial.Authority));
            opts.AllowedHandlerAddresses.Add(redirector.BaseUri.GetLeftPart(UriPartial.Authority));
        });
        using var client = CreateHeaderTenantClient(server.BaseUri, "tenant-redirect");

        using var response = await RegisterAsync(client, "dep-redirect", redirector.BaseUri);

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(Volatile.Read(ref redirectorHits)).IsEqualTo(1);
        await Assert.That(Volatile.Read(ref targetHits)).IsEqualTo(0);
    }

    /// <summary>
    /// The HMAC key rotates from k1 to k2 with an overlap. During the overlap the server signs with k2 and still accepts k1,
    /// and a worker signs with k1 and already accepts k2, so registration works and both keys authenticate a callback. A key
    /// id that the receiver does not hold, a key that does not match its id, and a request without an id signed with the
    /// old key are refused. After the overlap a worker that holds only k2 refuses k1.
    /// </summary>
    [Test]
    public async Task TransportKeysRotateWithOverlap()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequiredBaseConnection());
        byte[] oldKey = RandomNumberGenerator.GetBytes(32);
        byte[] newKey = RandomNumberGenerator.GetBytes(32);
        string serviceJson = BuildCompiledService("rotation-flow").PortableJson;

        await using var overlapWorker = await StartKeyedSdkWorkerAsync("rotation-overlap", serviceJson, oldKey, "k1", ("k2", newKey));
        await using var rotatedWorker = await StartKeyedSdkWorkerAsync("rotation-done", serviceJson, newKey, "k2", null);
        await using var server = await StartTransportServerAsync(db.ConnectionString, "Development", opts =>
        {
            opts.HandlerTransportSigningKey = newKey;
            opts.HandlerTransportSigningKeyId = "k2";
            opts.HandlerTransportVerificationKeys["k1"] = oldKey;
        });
        using var client = CreateHeaderTenantClient(server.BaseUri, "tenant-rotation");

        using (var registered = await RegisterAsync(client, "dep-overlap", overlapWorker.BaseUri))
        {
            await Assert.That(registered.StatusCode).IsEqualTo(HttpStatusCode.Created);
        }

        using (var registered = await RegisterAsync(client, "dep-rotated", rotatedWorker.BaseUri))
        {
            await Assert.That(registered.StatusCode).IsEqualTo(HttpStatusCode.Created);
        }

        await Assert.That(await CallbackStatusAsync(server.BaseUri, oldKey, "k1")).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(await CallbackStatusAsync(server.BaseUri, newKey, "k2")).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(await CallbackStatusAsync(server.BaseUri, newKey, keyId: null)).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(await CallbackStatusAsync(server.BaseUri, oldKey, keyId: null)).IsEqualTo(HttpStatusCode.Unauthorized);
        await Assert.That(await CallbackStatusAsync(server.BaseUri, oldKey, "k2")).IsEqualTo(HttpStatusCode.Unauthorized);
        await Assert.That(await CallbackStatusAsync(server.BaseUri, oldKey, "k9")).IsEqualTo(HttpStatusCode.Unauthorized);

        await Assert.That(await DiscoveryStatusAsync(overlapWorker.BaseUri, oldKey, "k1")).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(await DiscoveryStatusAsync(overlapWorker.BaseUri, newKey, "k2")).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(await DiscoveryStatusAsync(rotatedWorker.BaseUri, newKey, "k2")).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(await DiscoveryStatusAsync(rotatedWorker.BaseUri, oldKey, "k1")).IsEqualTo(HttpStatusCode.Unauthorized);
    }

    /// <summary>
    /// Outside Development the server does not start without mutual TLS or a named tenant, and it does not start with an
    /// empty worker allowlist. A named tenant with neither mutual TLS nor an HMAC key does not start either, because its
    /// callbacks would be authenticated by the lease token alone (DR-12). With a named tenant and an HMAC key it starts
    /// and refuses every other tenant; with mutual TLS it starts without a named tenant.
    /// </summary>
    [Test]
    public async Task OutsideDevelopmentStartupNeedsMutualTlsOrANamedTenant()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequiredBaseConnection());
        byte[] leaseKey = RandomNumberGenerator.GetBytes(32);

        var noTenant = await Assert.ThrowsAsync<OptionsValidationException>(async () =>
        {
            await using var app = await StartTransportServerAsync(db.ConnectionString, "Production", opts =>
            {
                opts.LeaseSigningKey = leaseKey;
                opts.AllowedHandlerAddresses.Add(AllowedWorkerOrigin);
            });
        });
        await Assert.That(noTenant!.Message).Contains("SingleTenant");

        var noAllowlist = await Assert.ThrowsAsync<OptionsValidationException>(async () =>
        {
            await using var app = await StartTransportServerAsync(db.ConnectionString, "Staging", opts =>
            {
                opts.LeaseSigningKey = leaseKey;
                opts.SingleTenant = "tenant-one";
            });
        });
        await Assert.That(noAllowlist!.Message).Contains("AllowedHandlerAddresses");

        var noCallbackAuthentication = await Assert.ThrowsAsync<OptionsValidationException>(async () =>
        {
            await using var app = await StartTransportServerAsync(db.ConnectionString, "Production", opts =>
            {
                opts.LeaseSigningKey = leaseKey;
                opts.AllowedHandlerAddresses.Add(AllowedWorkerOrigin);
                opts.SingleTenant = "tenant-one";
            });
        });
        await Assert.That(noCallbackAuthentication!.Message).Contains("HandlerTransportSigningKey");

        await using (var named = await StartTransportServerAsync(db.ConnectionString, "Production", opts =>
        {
            opts.LeaseSigningKey = leaseKey;
            opts.AllowedHandlerAddresses.Add(AllowedWorkerOrigin);
            opts.SingleTenant = "tenant-one";
            opts.HandlerTransportSigningKey = RandomNumberGenerator.GetBytes(32);
            opts.RequireAuthenticatedCalls = false;
            opts.AllowTenantHeaderFallback = true;
        }))
        {
            using var served = CreateHeaderTenantClient(named.BaseUri, "tenant-one");
            using var other = CreateHeaderTenantClient(named.BaseUri, "tenant-two");
            using var servedResponse = await served.GetAsync("/bifrost/v1/deployments");
            using var otherResponse = await other.GetAsync("/bifrost/v1/deployments");
            await Assert.That(servedResponse.StatusCode).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(otherResponse.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        }

        using var clientCertificate = CreateSelfSignedCertificate("CN=bifrost-server-client", TimeSpan.FromMinutes(-5), TimeSpan.FromHours(2));
        await using (var mutual = await StartTransportServerAsync(db.ConnectionString, "Production", opts =>
        {
            opts.LeaseSigningKey = leaseKey;
            opts.AllowedHandlerAddresses.Add(AllowedWorkerOrigin);
            opts.HandlerClientCertificate = clientCertificate;
            opts.RequireHandlerClientCertificate = true;
            opts.RequireAuthenticatedCalls = false;
            opts.AllowTenantHeaderFallback = true;
        }))
        {
            using var any = CreateHeaderTenantClient(mutual.BaseUri, "tenant-two");
            using var response = await any.GetAsync("/bifrost/v1/deployments");
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        }
    }

    private static string RequiredBaseConnection() =>
        Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is { Length: > 0 } configured
            ? configured
            : throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN: a database case that did not run is a failure.");

    private static async Task<HttpStatusCode> CallbackStatusAsync(Uri serverBaseUri, byte[] key, string? keyId)
    {
        using var client = CreateKeyedHttp2Client(serverBaseUri, key, keyId);
        using var content = new ByteArrayContent(Encoding.UTF8.GetBytes("null"));
        content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/json");
        using var response = await client.PostAsync("/bifrost/v1/memos:write", content);
        return response.StatusCode;
    }

    private static async Task<HttpStatusCode> DiscoveryStatusAsync(Uri workerBaseUri, byte[] key, string keyId)
    {
        using var client = CreateKeyedHttp2Client(workerBaseUri, key, keyId);
        using var response = await client.GetAsync("/bifrost/v1/discovery");
        return response.StatusCode;
    }

    private static HttpClient CreateKeyedHttp2Client(Uri baseUri, byte[] key, string? keyId)
    {
        var signer = new BifrostTransportSigningHandler(new SocketsHttpHandler { EnableMultipleHttp2Connections = true }, key)
        {
            SigningKeyId = keyId,
        };
        return new HttpClient(signer, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
    }

    private static HttpClient CreateHeaderTenantClient(Uri baseUri, string tenant)
    {
        var client = CreateRawHttp2Client(baseUri);
        client.DefaultRequestHeaders.Add("X-Bifrost-Tenant", tenant);
        return client;
    }

    private static Task<HttpResponseMessage> RegisterAsync(HttpClient client, string deploymentId, Uri workerBaseUri) =>
        client.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest { DeploymentId = deploymentId, BaseUri = workerBaseUri }));

    private static async Task<RunningApp> StartTransportServerAsync(
        string connectionString,
        string environment,
        Action<BifrostServerOptions> configure)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = environment });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            if (environment == "Development")
            {
                opts.UseInsecureDevelopmentDefaults();
            }

            opts.DefaultPoolCapacity = 8;
            configure(opts);
        });
        var app = builder.Build();
        app.MapBifrostServer();
        try
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }

        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<RunningApp> StartPlainAppAsync(Action<WebApplication> map)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));
        var app = builder.Build();
        try
        {
            map(app);
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
            return new RunningApp(app, new Uri(app.Urls.First()));
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }

    private static async Task<RunningApp> StartKeyedSdkWorkerAsync(
        string deploymentName,
        string serviceJson,
        byte[] signingKey,
        string signingKeyId,
        (string KeyId, byte[] Key)? verificationKey)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services.AddBifrostHandlerSdk(
            opts =>
            {
                opts.DeploymentName = deploymentName;
                opts.TransportSigningKey = signingKey;
                opts.TransportSigningKeyId = signingKeyId;
                if (verificationKey is { } extra)
                {
                    opts.TransportVerificationKeys[extra.KeyId] = extra.Key;
                }
            },
            registry => registry
                .AddPortableServiceJson(serviceJson)
                .AddWorkflowEvaluator("rotation-flow", 1, "secure.state", 1, (item, _) =>
                    ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false }))
                .AddRawJobHandler("secure-job", 1, (_, _, _) => ValueTask.FromResult(JsonSerializerElementOk())));
        var app = builder.Build();
        try
        {
            app.MapBifrostHandlerSdk();
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
            return new RunningApp(app, new Uri(app.Urls.First()));
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }

    private static System.Text.Json.JsonElement JsonSerializerElementOk() =>
        System.Text.Json.JsonSerializer.SerializeToElement(new { ok = true }, WireOptions);

    /// <summary>A worker handler that counts each request it receives and answers 404 without a network call.</summary>
    private sealed class CountingHandler(Action onRequest) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            onRequest();
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound) { RequestMessage = request });
        }
    }
}
