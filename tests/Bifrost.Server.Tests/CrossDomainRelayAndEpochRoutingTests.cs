// =============================================================================
// <copyright file="CrossDomainRelayAndEpochRoutingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed class CrossDomainRelayAndEpochRoutingTests
{
    private static readonly JsonSerializerOptions WireJson = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    [Test]
    public async Task AnInterruptedRelayBodyRetriesTheSameInvocation(CancellationToken ct)
    {
        using var handler = new InterruptedBodyHandler();
        using var client = new HttpClient(handler, disposeHandler: false);
        using var relay = new CrossDomainHttpRelayClient(client);
        var request = new CrossDomainInvocationHttpRequest(
            Guid.NewGuid(), "source", "target", Guid.NewGuid(), Guid.NewGuid(), 1, "digest", "AQ==", "{}");

        var reply = await relay.RelayInvocationAsync(new Uri("https://relay.example/"), request, maxAttempts: 2, ct: ct);

        await Assert.That(handler.Calls).IsEqualTo(2);
        await Assert.That(reply.Body.Completed).IsTrue();
    }

    private sealed class InterruptedBodyHandler : HttpMessageHandler
    {
        internal int Calls { get; private set; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
        {
            this.Calls++;
            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = this.Calls == 1
                    ? new StreamContent(new InterruptedStream())
                    : new StringContent("""{"status":1,"completed":true}"""),
            });
        }
    }

    private sealed class InterruptedStream() : MemoryStream([1])
    {
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            ValueTask.FromException<int>(new IOException("Connection interrupted after headers."));
    }

    [Test]
    public async Task Http2CrossDomainRelayDeduplicatesAndBucketEpochMiddlewareFencesStaleWriters(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        string dbSource = $"bifrost_srvs_{Guid.NewGuid():N}"[..31];
        string dbTarget = $"bifrost_srvt_{Guid.NewGuid():N}"[..31];
        NpgsqlDataSource? dsSource = null;
        NpgsqlDataSource? dsTarget = null;
        WebApplication? appA = null;
        WebApplication? appB = null;
        try
        {
            await CreateDatabaseAsync(baseConn, dbSource, ct);
            await CreateDatabaseAsync(baseConn, dbTarget, ct);
            dsSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbSource }.ConnectionString);
            dsTarget = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = dbTarget }.ConnectionString);

            foreach (NpgsqlDataSource ds in new[] { dsSource, dsTarget })
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct);
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, ct);
                await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), tx, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await CrossDomainRelayAndEpochRouting.InitializeBucketAsync(dsSource, "bucket-http-1", "cell-a", ct);

            byte[] sharedAuth = System.Security.Cryptography.RandomNumberGenerator.GetBytes(32);

            appB = await StartServerAsync(dsTarget, dsSource, "cell-b", null, sharedAuth, ct);
            Uri uriB = new(appB.Urls.First());

            var endpoints = new Dictionary<string, string>(StringComparer.Ordinal) { ["cell-b"] = uriB.ToString() };
            appA = await StartServerAsync(dsSource, dsSource, "cell-a", endpoints, sharedAuth, ct);
            Uri uriA = new(appA.Urls.First());

            using var handler = new SocketsHttpHandler { AllowAutoRedirect = false, EnableMultipleHttp2Connections = true };
            using var http = new HttpClient(handler)
            {
                DefaultRequestVersion = HttpVersion.Version20,
                DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
            var relay = new CrossDomainHttpRelayClient(http, sharedAuth);

            Guid runId = Guid.CreateVersion7();
            Guid visitId = Guid.CreateVersion7();
            const string contractDigest = "sha256:http2.contract.v1";
            const string reqJson = """{"item":"widget"}""";
            const string repJson = """{"ok":true}""";

            CrossDomainInvocationHttpRequest inv = await CrossDomainRelayAndEpochRouting.BeginCrossDomainInvocationAsync(
                dsSource, "domain-a", "domain-b", runId, visitId, 1, contractDigest, reqJson, ct);

            using (HttpResponseMessage unsignedInv = await http.PostAsJsonAsync(new Uri(uriB, CrossDomainRelayAndEpochRouting.InvocationsRoute), inv, ct))
            {
                await Assert.That(unsignedInv.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);
            }

            (HttpStatusCode s1, CrossDomainInvocationHttpResponse b1) = await relay.RelayInvocationAsync(uriB, inv, ct: ct);
            (HttpStatusCode s2, CrossDomainInvocationHttpResponse b2) = await relay.RelayInvocationAsync(uriB, inv, ct: ct);
            await Assert.That(s1).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(s2).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(b1.Status).IsEqualTo((short)1);
            await Assert.That(b2.Status).IsEqualTo((short)2);
            await Assert.That(b2.TargetRunId).IsEqualTo(b1.TargetRunId);

            (HttpStatusCode sConf, CrossDomainInvocationHttpResponse bConf) = await relay.RelayInvocationAsync(
                uriB,
                inv with { RequestFingerprintBase64 = CrossDomainRelayAndEpochRouting.ComputeFingerprintBase64("""{"item":"tampered"}""") },
                ct: ct);
            await Assert.That(sConf).IsEqualTo(HttpStatusCode.Conflict);
            await Assert.That(bConf.Status).IsEqualTo((short)3);

            CrossDomainReplyHttpRequest reply = await CrossDomainRelayAndEpochRouting.CompleteCrossDomainInvocationAsync(
                dsTarget, inv.InvocationId, repJson, ct);

            using (HttpResponseMessage unsignedReply = await http.PostAsJsonAsync(new Uri(uriA, CrossDomainRelayAndEpochRouting.RepliesRoute), reply, ct))
            {
                await Assert.That(unsignedReply.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);
            }

            (HttpStatusCode r1, CrossDomainReplyHttpResponse rb1) = await relay.RelayReplyAsync(uriA, reply, ct: ct);
            (HttpStatusCode r2, CrossDomainReplyHttpResponse rb2) = await relay.RelayReplyAsync(uriA, reply, ct: ct);
            (HttpStatusCode rConf, _) = await relay.RelayReplyAsync(
                uriA,
                reply with { ReplyFingerprintBase64 = CrossDomainRelayAndEpochRouting.ComputeFingerprintBase64("""{"ok":false}""") },
                ct: ct);
            await Assert.That(r1).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(rb1.Status).IsEqualTo((short)1);
            await Assert.That(r2).IsEqualTo(HttpStatusCode.OK);
            await Assert.That(rb2.Status).IsEqualTo((short)2);
            await Assert.That(rConf).IsEqualTo(HttpStatusCode.Conflict);

            using (var missingEpoch = new HttpRequestMessage(HttpMethod.Get, new Uri(uriB, "/bucket-probe"))
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            })
            {
                missingEpoch.Headers.Add(CrossDomainRelayAndEpochRouting.BucketIdHeader, "bucket-http-1");
                using HttpResponseMessage resp = await http.SendAsync(missingEpoch, ct);
                await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
            }

            using (var reqOk = new HttpRequestMessage(HttpMethod.Get, new Uri(uriA, "/bucket-probe"))
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            })
            {
                reqOk.Headers.Add(CrossDomainRelayAndEpochRouting.BucketIdHeader, "bucket-http-1");
                reqOk.Headers.Add(CrossDomainRelayAndEpochRouting.BucketEpochHeader, "1");
                using HttpResponseMessage resp = await http.SendAsync(reqOk, ct);
                await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.OK);
                await Assert.That(resp.Version).IsEqualTo(HttpVersion.Version20);
            }

            bool rejectedMove = await CrossDomainRelayAndEpochRouting.ExecuteBucketMoveAsync(
                dsSource, dsTarget, "bucket-http-1", "cell-a", "cell-b", sourceEpoch: 99, ct);
            await Assert.That(rejectedMove).IsFalse();

            bool moved = await CrossDomainRelayAndEpochRouting.ExecuteBucketMoveAsync(
                dsSource, dsTarget, "bucket-http-1", "cell-a", "cell-b", 1, ct);
            await Assert.That(moved).IsTrue();

            using (var staleOnA = new HttpRequestMessage(HttpMethod.Get, new Uri(uriA, "/bucket-probe"))
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            })
            {
                staleOnA.Headers.Add(CrossDomainRelayAndEpochRouting.BucketIdHeader, "bucket-http-1");
                staleOnA.Headers.Add(CrossDomainRelayAndEpochRouting.BucketEpochHeader, "1");
                using HttpResponseMessage resp = await http.SendAsync(staleOnA, ct);
                await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.TemporaryRedirect);
                await Assert.That(resp.Headers.GetValues(CrossDomainRelayAndEpochRouting.CurrentEpochHeader).Single()).IsEqualTo("2");
                await Assert.That(resp.Headers.GetValues(CrossDomainRelayAndEpochRouting.CurrentOwnerHeader).Single()).IsEqualTo("cell-b");
            }

            using (var staleOnB = new HttpRequestMessage(HttpMethod.Get, new Uri(uriB, "/bucket-probe"))
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            })
            {
                staleOnB.Headers.Add(CrossDomainRelayAndEpochRouting.BucketIdHeader, "bucket-http-1");
                staleOnB.Headers.Add(CrossDomainRelayAndEpochRouting.BucketEpochHeader, "1");
                using HttpResponseMessage resp = await http.SendAsync(staleOnB, ct);
                await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
            }

            using (var freshOnB = new HttpRequestMessage(HttpMethod.Get, new Uri(uriB, "/bucket-probe"))
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            })
            {
                freshOnB.Headers.Add(CrossDomainRelayAndEpochRouting.BucketIdHeader, "bucket-http-1");
                freshOnB.Headers.Add(CrossDomainRelayAndEpochRouting.BucketEpochHeader, "2");
                using HttpResponseMessage resp = await http.SendAsync(freshOnB, ct);
                await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            }
        }
        finally
        {
            if (appA is not null)
            {
                await appA.DisposeAsync();
            }

            if (appB is not null)
            {
                await appB.DisposeAsync();
            }

            if (dsSource is not null)
            {
                await dsSource.DisposeAsync();
            }

            if (dsTarget is not null)
            {
                await dsTarget.DisposeAsync();
            }

            await DropDatabaseAsync(baseConn, dbSource);
            await DropDatabaseAsync(baseConn, dbTarget);
        }
    }

    [Test]
    public async Task AddBifrostServerAndMapBifrostServerOperationalizeR14RoutesFencingAndRelaysByDefault(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        string dbName = $"bifrost_r14def_{Guid.NewGuid():N}"[..31];
        NpgsqlDataSource? ds = null;
        WebApplication? app = null;

        try
        {
            await CreateDatabaseAsync(baseConn, dbName, ct);
            string connStr = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbName }.ConnectionString;
            ds = BifrostNpgsqlDataSourceDefaults.CreatePooled(connStr);

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, ct);
                await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), tx, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await CrossDomainRelayAndEpochRouting.InitializeBucketAsync(ds, "bucket-default-1", "cell-alpha", ct);

            byte[] sharedKey = new byte[32];
            for (int i = 0; i < sharedKey.Length; i++)
            {
                sharedKey[i] = (byte)(i + 7);
            }

            WebApplicationBuilder builder = WebApplication.CreateBuilder(
                new WebApplicationOptions { EnvironmentName = Microsoft.Extensions.Hosting.Environments.Development });
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                ProcessKestrel(kestrel);
            });
            builder.Services.AddBifrostServer(ds, opts =>
            {
                opts.AllowEphemeralSigningKey = false;
                opts.LeaseSigningKey = sharedKey;
                opts.AllowTenantHeaderFallback = true;
                opts.RequireAuthenticatedCalls = false;
                opts.CellId = "cell-alpha";
                opts.PeerCellEndpoints["cell-beta"] = new Uri("http://cell-beta.internal:8080");
                opts.R14RelayPollInterval = TimeSpan.FromMilliseconds(50);
            });

            app = builder.Build();
            app.MapBifrostServer();
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, ct);

            string baseUrl = app.Urls.First();
            using var handler = new SocketsHttpHandler { AllowAutoRedirect = false, EnableMultipleHttp2Connections = true };
            using var client = new HttpClient(handler)
            {
                BaseAddress = new Uri(baseUrl),
                DefaultRequestVersion = HttpVersion.Version20,
                DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };

            await Assert.That(
                CrossDomainHttpRelayClient.CombineEndpointUri(
                    new Uri("https://gateway.internal/cell-subpath/"),
                    CrossDomainRelayAndEpochRouting.InvocationsRoute).ToString())
                .IsEqualTo("https://gateway.internal/cell-subpath/bifrost/v1/domains/invocations");

            using HttpResponseMessage dirResp = await client.GetAsync("/bifrost/v1/buckets/bucket-default-1/directory", ct);
            await Assert.That(dirResp.StatusCode).IsEqualTo(HttpStatusCode.OK);

            using HttpResponseMessage moveResp = await client.PostAsJsonAsync(
                "/bifrost/v1/buckets/bucket-default-1/move",
                new BucketMoveHttpRequest("cell-alpha", "cell-beta", 1),
                ct);
            await Assert.That(moveResp.StatusCode).IsEqualTo(HttpStatusCode.OK);

            using var missingEpochReq = new HttpRequestMessage(HttpMethod.Get, "/bifrost/v1/buckets/bucket-default-1/directory")
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
            missingEpochReq.Headers.Add(CrossDomainRelayAndEpochRouting.BucketIdHeader, "bucket-default-1");
            using HttpResponseMessage missingEpochResp = await client.SendAsync(missingEpochReq, ct);
            await Assert.That(missingEpochResp.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);

            using var staleReq = new HttpRequestMessage(HttpMethod.Get, "/bifrost/v1/buckets/bucket-default-1/directory")
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
            staleReq.Headers.Add(CrossDomainRelayAndEpochRouting.BucketIdHeader, "bucket-default-1");
            staleReq.Headers.Add(CrossDomainRelayAndEpochRouting.BucketEpochHeader, "1");
            using HttpResponseMessage fencedResp = await client.SendAsync(staleReq, ct);
            await Assert.That(fencedResp.StatusCode).IsEqualTo(HttpStatusCode.TemporaryRedirect);
            await Assert.That(fencedResp.Headers.GetValues(CrossDomainRelayAndEpochRouting.CurrentEpochHeader).Single()).IsEqualTo("2");
            await Assert.That(fencedResp.Headers.GetValues(CrossDomainRelayAndEpochRouting.CurrentOwnerHeader).Single()).IsEqualTo("cell-beta");

            var invDto = await CrossDomainRelayAndEpochRouting.BeginCrossDomainInvocationAsync(
                ds,
                "domain-default",
                "domain-default",
                Guid.CreateVersion7(),
                Guid.CreateVersion7(),
                1,
                "sha256:default-r14",
                "{\"ok\":true}",
                ct);
            using HttpResponseMessage unauthInvResp = await client.PostAsJsonAsync(CrossDomainRelayAndEpochRouting.InvocationsRoute, invDto, ct);
            await Assert.That(unauthInvResp.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

            var relayClient = app.Services.GetRequiredService<CrossDomainHttpRelayClient>();
            var (invStatus, _) = await relayClient.RelayInvocationAsync(client.BaseAddress ?? throw new InvalidOperationException("Expected non-null value."), invDto, maxAttempts: 1, ct);
            await Assert.That(invStatus).IsEqualTo(HttpStatusCode.OK);

            var replyDto = await CrossDomainRelayAndEpochRouting.CompleteCrossDomainInvocationAsync(
                ds,
                invDto.InvocationId,
                "{\"reply\":1}",
                ct);
            using HttpResponseMessage unauthReplyResp = await client.PostAsJsonAsync(CrossDomainRelayAndEpochRouting.RepliesRoute, replyDto, ct);
            await Assert.That(unauthReplyResp.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

            var (replyStatus, _) = await relayClient.RelayReplyAsync(client.BaseAddress ?? throw new InvalidOperationException("Expected non-null value."), replyDto, maxAttempts: 1, ct);
            await Assert.That(replyStatus).IsEqualTo(HttpStatusCode.OK);

            byte[] derivedEscrowKey = System.Security.Cryptography.HMACSHA256.HashData(sharedKey, "bifrost-escrow-auth-v1"u8);
            Guid tid = Guid.CreateVersion7();
            using HttpResponseMessage badMacCredit = await client.PostAsJsonAsync(
                CrossDomainRelayAndEpochRouting.EscrowCreditRoute,
                new EscrowCreditHttpRequest(tid, "default", "u-bad", "cell-beta", "cell-alpha", 1, Convert.ToBase64String(new byte[32])),
                ct);
            await Assert.That(badMacCredit.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

            string wrongTargetMac = CrossDomainRelayAndEpochRouting.SignEscrowCertificateBase64(
                derivedEscrowKey, tid, "default", "u-wrong", "cell-beta", "cell-other", 1);
            using HttpResponseMessage wrongTargetCredit = await client.PostAsJsonAsync(
                CrossDomainRelayAndEpochRouting.EscrowCreditRoute,
                new EscrowCreditHttpRequest(tid, "default", "u-wrong", "cell-beta", "cell-other", 1, wrongTargetMac),
                ct);
            await Assert.That(wrongTargetCredit.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

            using HttpResponseMessage auditResp = await client.GetAsync("/bifrost/v1/escrow/audit/default", ct);
            await Assert.That(auditResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        }
        finally
        {
            if (app is not null)
            {
                await app.DisposeAsync();
            }

            if (ds is not null)
            {
                await ds.DisposeAsync();
            }

            await DropDatabaseAsync(baseConn, dbName);
        }

        static void ProcessKestrel(KestrelServerOptions kestrel)
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        }
    }

    [Test]
    public async Task CrossDomainWorkflowStartAutomaticallyForwardsExecutesAndSettlesAttachAcrossTwoServers(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        string dbDomA = $"bifrost_xdoma_{Guid.NewGuid():N}"[..31];
        string dbDomB = $"bifrost_xdomb_{Guid.NewGuid():N}"[..31];
        NpgsqlDataSource? dsA = null;
        NpgsqlDataSource? dsB = null;
        WebApplication? appA = null;
        WebApplication? appB = null;
        WebApplication? workerB = null;
        try
        {
            await CreateDatabaseAsync(baseConn, dbDomA, ct);
            await CreateDatabaseAsync(baseConn, dbDomB, ct);
            string connA = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbDomA }.ConnectionString;
            string connB = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbDomB }.ConnectionString;
            dsA = BifrostNpgsqlDataSourceDefaults.CreatePooled(connA);
            dsB = BifrostNpgsqlDataSourceDefaults.CreatePooled(connB);

            foreach (NpgsqlDataSource ds in new[] { dsA, dsB })
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct);
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, ct);
                await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), tx, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            byte[] sharedKey = System.Security.Cryptography.RandomNumberGenerator.GetBytes(32);
            BifrostServerOptions? optsB = null;
            appB = await StartFullBifrostServerAsync(connB, opts =>
            {
                opts.LeaseSigningKey = sharedKey;
                opts.AllowEphemeralSigningKey = false;
                opts.DomainId = "domain-b";
                opts.CellId = "cell-b";
                opts.R14RelayPollInterval = TimeSpan.FromMilliseconds(25);
                optsB = opts;
            }, ct);
            Uri uriB = new(appB.Urls.First());

            appA = await StartFullBifrostServerAsync(connA, opts =>
            {
                opts.LeaseSigningKey = sharedKey;
                opts.AllowEphemeralSigningKey = false;
                opts.DomainId = "domain-a";
                opts.CellId = "cell-a";
                opts.R14RelayPollInterval = TimeSpan.FromMilliseconds(25);
                opts.PeerDomainEndpoints["domain-b"] = uriB;
            }, ct);
            Uri uriA = new(appA.Urls.First());
            TestValue.Required(optsB).PeerDomainEndpoints["domain-a"] = uriA;

            workerB = await StartTwoStepWorkerAsync(uriB, ct);
            Uri workerUriB = new(workerB.Urls.First());

            using var clientB = CreateHttp2TenantClient(uriB, "tenant-xdom");
            using (HttpResponseMessage regResp = await clientB.PostAsync(
                       "/bifrost/v1/deployments",
                       CreateJsonContent(new ServerRegisterDeploymentRequest
                       {
                           DeploymentId = "dep-domain-b",
                           BaseUri = workerUriB,
                           StateSchemaVersions = new Dictionary<string, int>(StringComparer.Ordinal) { ["test.xdom.state"] = 1 },
                       }),
                       ct))
            {
                await Assert.That(regResp.StatusCode).IsEqualTo(HttpStatusCode.Created);
            }

            using var clientA = CreateHttp2TenantClient(uriA, "tenant-xdom");
            const string scope = "domain-b:order-77";
            var startReq = new ServerWorkflowStartRequest
            {
                WorkflowName = "xdom-two-steps",
                WorkflowVersion = 1,
                Scope = scope,
                OperationKey = "op-order-77",
                InitialState = MakeXdomEnvelope(77, completedSteps: 0),
            };

            using (HttpResponseMessage startResp = await clientA.PostAsync("/bifrost/v1/workflows:start", CreateJsonContent(startReq), ct))
            {
                await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);
            }

            using HttpResponseMessage attachResp = await clientA.GetAsync(
                $"/bifrost/v1/workflows/xdom-two-steps/1:attach?scope={Uri.EscapeDataString(scope)}",
                ct);
            await Assert.That(attachResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            ServerWorkflowSnapshot? settled = JsonSerializer.Deserialize<ServerWorkflowSnapshot>(
                await attachResp.Content.ReadAsStringAsync(ct),
                WireJson);
            await Assert.That(settled).IsNotNull();
            await Assert.That(settled!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(settled.Scope).IsEqualTo(scope);
            await Assert.That(ReadXdomCompletedSteps(settled.State)).IsEqualTo(2);

            using (HttpResponseMessage replayResp = await clientA.PostAsync("/bifrost/v1/workflows:start", CreateJsonContent(startReq), ct))
            {
                await Assert.That(replayResp.StatusCode).IsEqualTo(HttpStatusCode.Created);
                ServerWorkflowSnapshot? replaySnap = JsonSerializer.Deserialize<ServerWorkflowSnapshot>(
                    await replayResp.Content.ReadAsStringAsync(ct),
                    WireJson);
                await Assert.That(replaySnap).IsNotNull();
                await Assert.That(replaySnap!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            }

            var conflictingReq = startReq with { OperationKey = "op-order-77-different" };
            using (HttpResponseMessage conflictResp = await clientA.PostAsync("/bifrost/v1/workflows:start", CreateJsonContent(conflictingReq), ct))
            {
                await Assert.That(conflictResp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
            }
        }
        finally
        {
            if (workerB is not null)
            {
                await workerB.DisposeAsync();
            }

            if (appA is not null)
            {
                await appA.DisposeAsync();
            }

            if (appB is not null)
            {
                await appB.DisposeAsync();
            }

            if (dsA is not null)
            {
                await dsA.DisposeAsync();
            }

            if (dsB is not null)
            {
                await dsB.DisposeAsync();
            }

            await DropDatabaseAsync(baseConn, dbDomA);
            await DropDatabaseAsync(baseConn, dbDomB);
        }
    }

    [Test]
    public async Task SaturatedEscrowPoolAutomaticallyBorrowsSpareUnitFromPeerServerCell(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        string dbCellA = $"bifrost_esca_{Guid.NewGuid():N}"[..31];
        string dbCellB = $"bifrost_escb_{Guid.NewGuid():N}"[..31];
        NpgsqlDataSource? dsA = null;
        NpgsqlDataSource? dsB = null;
        WebApplication? appA = null;
        WebApplication? appB = null;
        try
        {
            await CreateDatabaseAsync(baseConn, dbCellA, ct);
            await CreateDatabaseAsync(baseConn, dbCellB, ct);
            string connA = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbCellA }.ConnectionString;
            string connB = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbCellB }.ConnectionString;
            dsA = BifrostNpgsqlDataSourceDefaults.CreatePooled(connA);
            dsB = BifrostNpgsqlDataSourceDefaults.CreatePooled(connB);

            foreach (NpgsqlDataSource ds in new[] { dsA, dsB })
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct);
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, ct);
                await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), tx, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            const string pool = "escrow-pool-1";
            await CrossDomainRelayAndEpochRouting.SeedEscrowPoolAsync(dsA, pool, totalBudget: 2, protectedTenant: null, protectedFloor: 0, localUnits: [], ct);
            await CrossDomainRelayAndEpochRouting.SeedEscrowPoolAsync(dsB, pool, totalBudget: 2, protectedTenant: null, protectedFloor: 0, localUnits: ["unit-1", "unit-2"], ct);

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsA, ct))
            await using (var cmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at)
                VALUES ($1, 'tenant-escrow', 'escrow-wf', 1, 'scope-1', $2, clock_timestamp())
                """,
                connScope.Connection))
            {
                PgParamBuilder.For(cmd.Parameters)
                    .Text(pool)
                    .Uuid(Guid.CreateVersion7());
                await cmd.ExecuteNonQueryAsync(ct);
            }

            byte[] sharedKey = new byte[32];
            for (int i = 0; i < sharedKey.Length; i++)
            {
                sharedKey[i] = (byte)(i + 19);
            }

            BifrostServerOptions? optsB = null;
            appB = await StartFullBifrostServerAsync(connB, opts =>
            {
                opts.AllowEphemeralSigningKey = false;
                opts.LeaseSigningKey = sharedKey;
                opts.CellId = "cell-b";
                opts.R14RelayPollInterval = TimeSpan.FromMilliseconds(25);
                optsB = opts;
            }, ct);
            Uri uriB = new(appB.Urls.First());

            appA = await StartFullBifrostServerAsync(connA, opts =>
            {
                opts.AllowEphemeralSigningKey = false;
                opts.LeaseSigningKey = sharedKey;
                opts.CellId = "cell-a";
                opts.R14RelayPollInterval = TimeSpan.FromMilliseconds(25);
                opts.PeerCellEndpoints["cell-b"] = uriB;
            }, ct);
            Uri uriA = new(appA.Urls.First());
            TestValue.Required(optsB).PeerCellEndpoints["cell-a"] = uriA;

            using var clientA = CreateHttp2TenantClient(uriA, "tenant-escrow");
            using var clientB = CreateHttp2TenantClient(uriB, "tenant-escrow");

            int freeOnA = 0;
            int freeOnB = 2;
            int pendingOutboxOnB = 0;
            using var pollTimeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            pollTimeout.CancelAfter(TimeSpan.FromSeconds(5));
            while (!pollTimeout.Token.IsCancellationRequested)
            {
                using HttpResponseMessage auditA = await clientA.GetAsync($"/bifrost/v1/escrow/audit/{pool}", pollTimeout.Token);
                using HttpResponseMessage auditB = await clientB.GetAsync($"/bifrost/v1/escrow/audit/{pool}", pollTimeout.Token);
                using JsonDocument docA = JsonDocument.Parse(await auditA.Content.ReadAsStringAsync(pollTimeout.Token));
                using JsonDocument docB = JsonDocument.Parse(await auditB.Content.ReadAsStringAsync(pollTimeout.Token));
                freeOnA = docA.RootElement.GetProperty("freeUnits").GetInt32();
                freeOnB = docB.RootElement.GetProperty("freeUnits").GetInt32();
                pendingOutboxOnB = docB.RootElement.GetProperty("pendingOutbox").GetInt32();
                if (freeOnA == 1 && freeOnB == 1 && pendingOutboxOnB == 0)
                {
                    break;
                }

                await Task.Delay(25, pollTimeout.Token);
            }

            await Assert.That(freeOnA).IsEqualTo(1);
            await Assert.That(freeOnB).IsEqualTo(1);
            await Assert.That(pendingOutboxOnB).IsEqualTo(0);
            await Assert.That(appB.Services.GetRequiredService<CapacityEscrowTransferLane>().SubmittedCount).IsGreaterThan(0L);
        }
        finally
        {
            if (appA is not null)
            {
                await appA.DisposeAsync();
            }

            if (appB is not null)
            {
                await appB.DisposeAsync();
            }

            if (dsA is not null)
            {
                await dsA.DisposeAsync();
            }

            if (dsB is not null)
            {
                await dsB.DisposeAsync();
            }

            await DropDatabaseAsync(baseConn, dbCellA);
            await DropDatabaseAsync(baseConn, dbCellB);
        }
    }

    private static async Task<WebApplication> StartFullBifrostServerAsync(
        string connectionString,
        Action<BifrostServerOptions> configure,
        CancellationToken ct)
    {
        WebApplicationBuilder builder = WebApplication.CreateSlimBuilder(
            new WebApplicationOptions { EnvironmentName = Microsoft.Extensions.Hosting.Environments.Development });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultPoolCapacity = 8;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(20);
            configure(opts);
        });
        WebApplication app = builder.Build();
        try
        {
            app.MapBifrostServer();
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, ct);
            return app;
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }

    private static async Task<WebApplication> StartTwoStepWorkerAsync(Uri serverBaseUri, CancellationToken ct)
    {
        string portableJson = (ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "test-xdom-svc",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 8, 8, 1, 8)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("xdom-two-steps", 1),
                    "test.xdom.state",
                    "step1",
                    [
                        new NodeDefinition(
                            "step1",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "step2")],
                            Function: new BindingReference("test.step1", ["test.xdom.state"], "test.xdom.state")),
                        new NodeDefinition(
                            "step2",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                            Function: new BindingReference("test.step2", ["test.xdom.state"], "test.xdom.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        }).Service ?? throw new InvalidOperationException("Expected non-null value.")).PortableJson;

        string deadlineUtc = DateTimeOffset.UtcNow.AddHours(1).ToString("O", CultureInfo.InvariantCulture);
        WebApplicationBuilder builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostHandlerSdk(
            opts =>
            {
                opts.DeploymentName = "dep-domain-b";
                opts.ServerBaseUri = serverBaseUri;
                opts.AutoRegisterDeployment = false;
                opts.HeartbeatInterval = TimeSpan.FromSeconds(5);
            },
            registry =>
            {
                registry.AddPortableServiceJson(portableJson);
                registry.AddWorkflowStartDescriptor(new HandlerWorkflowStartDescriptorV1
                {
                    WorkflowName = "xdom-two-steps",
                    WorkflowVersion = 1,
                    StateSchemaId = "test.xdom.state",
                    StateSchemaVersion = 1,
                    EntryNode = "step1",
                    JobName = "xdom-step-job",
                    JobVersion = 1,
                    RequestSchemaId = "test.xdom.req",
                    OperationKey = "step-1",
                    ConstantInput = JsonSerializer.SerializeToElement(new XdomStepInput(1), WireJson),
                    DefaultDeadlineSeconds = 3600,
                });
                registry.AddJobHandler<XdomStepInput, XdomStepOutput>(
                    "xdom-step-job",
                    1,
                    (ctx, req, _) =>
                    {
                        if (ctx.ContinuationContext is { } cont)
                        {
                            JsonElement currentPayload = cont.CurrentState.Payload is JsonElement el
                                ? el
                                : JsonSerializer.SerializeToElement(cont.CurrentState.Payload, WireJson);
                            XdomFlowState current = JsonSerializer.Deserialize<XdomFlowState>(currentPayload.GetRawText(), WireJson) ?? throw new InvalidOperationException("Expected non-null value.");
                            StateEnvelopeV1 nextEnv = MakeXdomEnvelope(current.OrderId, current.CompletedSteps + 1);
                            string? nextNode = string.Equals(cont.CurrentNode, "step1", StringComparison.Ordinal) ? "step2" : null;
                            StagedDispatchIntentV1? nextDispatch = nextNode is null
                                ? null
                                : new StagedDispatchIntentV1
                                {
                                    JobName = "xdom-step-job",
                                    JobVersion = 1,
                                    Request = new XdomStepInput(2),
                                    RequestSchemaId = "test.xdom.req",
                                    OperationKey = "step-2",
                                    DeadlineUtc = deadlineUtc,
                                };
                            ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = cont.ExpectedRunRevision,
                                NextState = nextEnv,
                                NextNode = nextNode,
                                LoopIterations = cont.LoopIterations,
                                NextDispatch = nextDispatch,
                            });
                        }

                        return ValueTask.FromResult(new XdomStepOutput(req.Ordinal));
                    });
            });
        WebApplication app = builder.Build();
        try
        {
            app.MapBifrostHandlerSdk();
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, ct);
            return app;
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }

    private static HttpClient CreateHttp2TenantClient(Uri baseUri, string tenant)
    {
        var handler = new SocketsHttpHandler { EnableMultipleHttp2Connections = true };
        var client = new HttpClient(handler, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        client.DefaultRequestHeaders.Add("X-Bifrost-Tenant", tenant);
        return client;
    }

    private static ByteArrayContent CreateJsonContent<T>(T value)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(value, WireJson);
        var content = new ByteArrayContent(bytes);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return content;
    }

    private static StateEnvelopeV1 MakeXdomEnvelope(int orderId, int completedSteps)
    {
        JsonElement payload = JsonSerializer.SerializeToElement(new XdomFlowState(orderId, completedSteps), WireJson);
        return new StateEnvelopeV1
        {
            SchemaId = "test.xdom.state",
            SchemaVersion = 1,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };
    }

    private static int ReadXdomCompletedSteps(StateEnvelopeV1 envelope)
    {
        JsonElement el = envelope.Payload is JsonElement existing
            ? existing
            : JsonSerializer.SerializeToElement(envelope.Payload, WireJson);
        var state = JsonSerializer.Deserialize<XdomFlowState>(el.GetRawText(), WireJson)
            ?? throw new InvalidOperationException("Missing XdomFlowState payload.");
        return state.CompletedSteps;
    }

    private sealed record XdomFlowState(int OrderId, int CompletedSteps);

    private sealed record XdomStepInput(int Ordinal);

    private sealed record XdomStepOutput(int Ordinal);

    private static async Task<WebApplication> StartServerAsync(
        NpgsqlDataSource workflowDb,
        NpgsqlDataSource controlDb,
        string localCellId,
        IReadOnlyDictionary<string, string>? cellEndpoints,
        byte[] authSigningKey,
        CancellationToken ct)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.ConfigureKestrel(options =>
        {
            options.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        WebApplication app = builder.Build();
        try
        {
            app.UseBucketEpochRouting(controlDb, localCellId, cellEndpoints);
            app.MapGroup("/bifrost/v1").MapDefaultDistributedR14Routes(
                appBuilder: null,
                "/bifrost/v1",
                new BifrostServerOptions { CellId = localCellId },
                workflowDb,
                new Bifrost.Durable.Workflow.Kernel.BucketEpochDirectoryCache(),
                new Bifrost.Durable.Workflow.Kernel.CapacityEscrowCoordinator(authSigningKey));
            app.MapGet("/bucket-probe", () => Results.Ok(new { cell = localCellId }));
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, ct);
            return app;
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }

    private static async Task CreateDatabaseAsync(string baseConn, string dbName, CancellationToken ct)
    {
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn, ct);
        var admin = adminScope.Connection;
        await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), admin);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task DropDatabaseAsync(string baseConn, string dbName)
    {
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn);
        var admin = adminScope.Connection;
        await using var term = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            admin);
        PgParamBuilder.For(term.Parameters).Text(dbName);
        await term.ExecuteNonQueryAsync();
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(dbName)}", admin);
        await drop.ExecuteNonQueryAsync();
    }
}
