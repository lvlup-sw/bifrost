// =============================================================================
// <copyright file="ServerRemediationClustersTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Bifrost.Server.Tests;

public sealed partial class ServerRemediationClustersTests
{
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
        TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
    };

    [Test]
    public async Task FailClosedStartupSigningKeyProductionGuardAndAuthenticatedIdentityClaimRulesHold()
    {
        if (GetBaseConnectionString() is not { } baseConn)
        {
            return;
        }

        await using var db = await CreatePrivateDatabaseAsync(baseConn);

        var noKeyBuilder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Staging" });
        noKeyBuilder.Logging.ClearProviders();
        noKeyBuilder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0, l => l.Protocols = HttpProtocols.Http2));
        noKeyBuilder.Services.AddBifrostServer(db.ConnectionString);
        await using (var noKeyApp = noKeyBuilder.Build())
        {
            noKeyApp.MapBifrostServer();
            await Assert.ThrowsAsync<OptionsValidationException>(async () => await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(noKeyApp));
        }

        var prodDevBuilder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Production" });
        prodDevBuilder.Logging.ClearProviders();
        prodDevBuilder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0, l => l.Protocols = HttpProtocols.Http2));
        prodDevBuilder.Services.AddBifrostServer(db.ConnectionString, opts => opts.UseInsecureDevelopmentDefaults());
        await using (var prodDevApp = prodDevBuilder.Build())
        {
            prodDevApp.MapBifrostServer();
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(prodDevApp));
        }

        byte[] signingKey = RandomNumberGenerator.GetBytes(32);
        var secureBuilder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Production" });
        secureBuilder.Logging.ClearProviders();
        secureBuilder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0, l => l.Protocols = HttpProtocols.Http2));
        secureBuilder.Services
            .AddAuthentication("MultiIdentityTest")
            .AddScheme<AuthenticationSchemeOptions, MultiIdentityAuthHandler>("MultiIdentityTest", _ => { });
        secureBuilder.Services.AddAuthorization();
        secureBuilder.Services.AddBifrostServer(db.ConnectionString, opts =>
        {
            opts.LeaseSigningKey = signingKey;
            opts.AllowTenantHeaderFallback = true;
            opts.RequireAuthenticatedCalls = true;
            opts.TenantClaimType = "bifrost:tenant";
            opts.SingleTenant = "tenant-clean";
            opts.HandlerTransportSigningKey = RandomNumberGenerator.GetBytes(32);
            opts.AllowedHandlerAddresses.Add("https://workers.invalid:8443");
        });

        await using var secureApp = secureBuilder.Build();
        secureApp.UseAuthentication();
        secureApp.UseAuthorization();
        secureApp.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(secureApp);
        try
        {
            Uri baseUri = new(secureApp.Urls.First());

            using var unauthHttp = CreateHttp2Client(baseUri);
            unauthHttp.DefaultRequestHeaders.Add("X-Bifrost-Tenant", "spoofed-header-tenant");
            var unauthResp = await unauthHttp.GetAsync("/bifrost/v1/deployments");
            await Assert.That(unauthResp.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

            using var spoofSecondaryHttp = CreateHttp2Client(baseUri);
            spoofSecondaryHttp.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "secondary-unauthenticated-claim");
            spoofSecondaryHttp.DefaultRequestHeaders.Add("X-Bifrost-Tenant", "spoofed-header-tenant");
            var spoofSecondaryResp = await spoofSecondaryHttp.GetAsync("/bifrost/v1/deployments");
            await Assert.That(spoofSecondaryResp.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

            using var validHttp = CreateHttp2Client(baseUri);
            validHttp.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "primary-tenant:tenant-clean");
            var validResp = await validHttp.GetAsync("/bifrost/v1/deployments");
            await Assert.That(validResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        }
        finally
        {
            await secureApp.StopAsync();
        }
    }

    [Test]
    public async Task IdenticalDeploymentIdsAcrossTenantsRemainIsolatedAndSecondReplicaSyncsWithoutRestart()
    {
        if (GetBaseConnectionString() is not { } baseConn)
        {
            return;
        }

        await using var db = await CreatePrivateDatabaseAsync(baseConn);
        var compiled = BuildSingleStepCompiledService("tenant-iso-flow");
        string serviceJson = compiled.PortableJson;

        int alphaWorkerHits = 0;
        int betaWorkerHits = 0;

        await using var workerAlpha = await StartSdkWorkerAsync("orders-alpha", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddBindingDescriptor("orders.key", ["orders.input"], "bifrost.fairness_key", "/alphaKey")
                .AddWorkflowEvaluator("tenant-iso-flow", 1, "orders.state", 1, (item, _) =>
                {
                    if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                    {
                        Interlocked.Increment(ref alphaWorkerHits);
                        JsonElement state = MakePayload(new { executedBy = "alpha" });
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = 0,
                                NextState = MakeEnvelope("orders.state", 1, state),
                                NextNode = null,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                });
        });

        await using var workerBeta = await StartSdkWorkerAsync("orders-beta", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddBindingDescriptor("orders.key", ["orders.input"], "bifrost.fairness_key", "/betaKey")
                .AddWorkflowEvaluator("tenant-iso-flow", 1, "orders.state", 1, (item, _) =>
                {
                    if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                    {
                        Interlocked.Increment(ref betaWorkerHits);
                        JsonElement state = MakePayload(new { executedBy = "beta" });
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = 0,
                                NextState = MakeEnvelope("orders.state", 1, state),
                                NextNode = null,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                });
        });

        await using var serverReplica1 = await StartServerHostAsync(db.ConnectionString);
        await using var serverReplica2 = await StartServerHostAsync(db.ConnectionString);

        using var alphaClient1 = CreateHttp2Client(serverReplica1.BaseUri, "tenant-alpha");
        using var betaClient1 = CreateHttp2Client(serverReplica1.BaseUri, "tenant-beta");
        using var alphaClient2 = CreateHttp2Client(serverReplica2.BaseUri, "tenant-alpha");

        var regAlpha = await alphaClient1.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "orders-v1",
                BaseUri = workerAlpha.BaseUri,
            }));
        await Assert.That(regAlpha.StatusCode).IsEqualTo(HttpStatusCode.Created);
        var alphaRegStatus = (await JsonSerializer.DeserializeAsync<ServerDeploymentStatus>(
            await regAlpha.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");

        var regBeta = await betaClient1.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "orders-v1",
                BaseUri = workerBeta.BaseUri,
            }));
        await Assert.That(regBeta.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var bindings1 = serverReplica1.App.Services.GetRequiredService<HttpRemoteContinuationBindings>();
        string graphDigest = alphaRegStatus.GraphDigest;
        JsonElement dualPayload = MakePayload(new { alphaKey = "key-from-alpha", betaKey = "key-from-beta" });
        var (alphaFastKey, alphaFast) = await bindings1.EvaluateKeyOrPointerAsync("tenant-alpha", "orders-v1", graphDigest, "orders.key", dualPayload, DateTimeOffset.UtcNow);
        var (betaFastKey, betaFast) = await bindings1.EvaluateKeyOrPointerAsync("tenant-beta", "orders-v1", graphDigest, "orders.key", dualPayload, DateTimeOffset.UtcNow);
        await Assert.That(alphaFast).IsTrue();
        await Assert.That(betaFast).IsTrue();
        await Assert.That(alphaFastKey).IsEqualTo("key-from-alpha");
        await Assert.That(betaFastKey).IsEqualTo("key-from-beta");

        var alphaOnReplica2 = await alphaClient2.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "tenant-iso-flow",
                WorkflowVersion = 1,
                Scope = "order-r2-alpha",
                InitialState = MakeEnvelope("orders.state", 1, MakePayload(new { init = true })),
            }));
        await Assert.That(alphaOnReplica2.StatusCode).IsEqualTo(HttpStatusCode.Created);
        var alphaSnap = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await alphaOnReplica2.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(ToElement(alphaSnap.State.Payload).GetProperty("executedBy").GetString()).IsEqualTo("alpha");
        await Assert.That(alphaWorkerHits).IsEqualTo(1);
        await Assert.That(betaWorkerHits).IsEqualTo(0);

        var betaOnReplica1 = await betaClient1.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "tenant-iso-flow",
                WorkflowVersion = 1,
                Scope = "order-r1-beta",
                InitialState = MakeEnvelope("orders.state", 1, MakePayload(new { init = true })),
            }));
        await Assert.That(betaOnReplica1.StatusCode).IsEqualTo(HttpStatusCode.Created);
        var betaSnap = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await betaOnReplica1.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(ToElement(betaSnap.State.Payload).GetProperty("executedBy").GetString()).IsEqualTo("beta");
        await Assert.That(betaWorkerHits).IsEqualTo(1);

        using var drain = await alphaClient1.PostAsync("/bifrost/v1/deployments/orders-v1:drain", null);
        await Assert.That(drain.StatusCode).IsEqualTo(HttpStatusCode.OK);
        using var betaClient2 = CreateHttp2Client(serverReplica2.BaseUri, "tenant-beta");
        await Task.WhenAll(Enumerable.Range(0, 8).Select(async index =>
        {
            bool alpha = index % 2 == 0;
            using var result = await (alpha ? alphaClient2 : betaClient2).PostAsync(
                "/bifrost/v1/workflows:start",
                JsonContent(new ServerWorkflowStartRequest
                {
                    WorkflowName = "tenant-iso-flow",
                    Scope = $"after-drain-{index}",
                    DeploymentId = index < 4 ? "orders-v1" : null,
                    InitialState = MakeEnvelope("orders.state", 1, MakePayload(new { init = true })),
                }));
            await Assert.That(result.StatusCode).IsEqualTo(alpha ? HttpStatusCode.Conflict : HttpStatusCode.Created);
        }));
        await Assert.That(alphaWorkerHits).IsEqualTo(1);
        await Assert.That(betaWorkerHits).IsEqualTo(5);
    }

    [Test]
    public async Task SlashScopesSubPathMountNonBlockingBufferedSignalsAndTerminalSignalRejectionHold()
    {
        if (GetBaseConnectionString() is not { } baseConn)
        {
            return;
        }

        await using var db = await CreatePrivateDatabaseAsync(baseConn);
        string serviceJson = BuildSingleStepCompiledService("slash-flow").PortableJson;

        await using var worker = await StartSdkWorkerAsync("slash-worker", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddWorkflowEvaluator("slash-flow", 1, "orders.state", 1, (item, _) =>
                {
                    if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                    {
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = 0,
                                NextState = item.CurrentState ?? throw new InvalidOperationException("Expected non-null value."),
                                NextNode = "step-1",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }

                    if (item.EvaluateKind == BindingEvaluateKindV1.SignalDelivered)
                    {
                        JsonElement arg = ToElement(item.Arguments[0]);
                        string sigName = arg.GetProperty("signalName").GetString()!;
                        if (!string.Equals(sigName, "payment-ok", StringComparison.Ordinal))
                        {
                            return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 1,
                                NextState = MakeEnvelope("orders.state", 1, MakePayload(new { paid = true })),
                                NextNode = null,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                });
        });

        await using var server = await StartServerHostAsync(db.ConnectionString, routePrefix: "/edge/custom/v1");
        using var mountedHttp = CreateHttp2Client(new Uri(server.BaseUri, "/edge/"), "tenant-slash");
        var client = new BifrostClient(mountedHttp)
        {
            ServerApiPrefix = "custom/v1",
        };

        var regResp = await mountedHttp.PostAsync(
            "custom/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "dep-slash-v1",
                BaseUri = worker.BaseUri,
            }));
        await Assert.That(regResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        const string slashScope = "org/west-2/order-42";
        var startResp = await mountedHttp.PostAsync(
            "custom/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "slash-flow",
                WorkflowVersion = 1,
                Scope = slashScope,
                InitialState = MakeEnvelope("orders.state", 1, MakePayload(new { paid = false })),
            }));
        await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var queried = await client.QueryWorkflowAsync("slash-flow", 1, slashScope);
        await Assert.That(queried).IsNotNull();
        await Assert.That(queried!.Scope).IsEqualTo(slashScope);
        await Assert.That(queried.Status).IsEqualTo("Waiting");

        var paused = await client.PauseWorkflowAsync("slash-flow", 1, slashScope);
        await Assert.That(paused.Status).IsEqualTo("Paused");

        var unrelatedBuffered = await client.SignalWorkflowAsync(
            "slash-flow",
            1,
            slashScope,
            new ClientWorkflowSignalRequest
            {
                SignalName = "unrelated-event",
                DeduplicationId = "dedup-unrelated",
                Payload = new { ignored = true },
            });
        await Assert.That(unrelatedBuffered.Status).IsEqualTo("Paused");

        var matchingBuffered = await client.SignalWorkflowAsync(
            "slash-flow",
            1,
            slashScope,
            new ClientWorkflowSignalRequest
            {
                SignalName = "payment-ok",
                DeduplicationId = "dedup-payment",
                Payload = new { amount = 99 },
            });
        await Assert.That(matchingBuffered.Status).IsEqualTo("Paused");

        var resumed = await client.ResumeWorkflowAsync("slash-flow", 1, slashScope);
        await Assert.That(resumed.Status).IsEqualTo("Succeeded");

        var attached = await client.AttachWorkflowAsync("slash-flow", 1, slashScope);
        await Assert.That((attached ?? throw new InvalidOperationException("Expected non-null value.")).Status).IsEqualTo("Succeeded");

        for (int attempt = 0; attempt < 2; attempt++)
        {
            var terminalSig = await mountedHttp.PostAsync(
                "custom/v1/workflows:signal",
                JsonContent(new ServerWorkflowSignalRequest
                {
                    WorkflowName = "slash-flow",
                    WorkflowVersion = 1,
                    Scope = slashScope,
                    SignalName = "payment-ok",
                    DeduplicationId = "dedup-after-terminal",
                    Payload = new { late = true },
                }));
            await Assert.That(terminalSig.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
        }
    }

    [Test]
    public async Task EffectScopeFenceQuarantineReviewCasePersistenceReopenInvocationRefreshAndJobIdempotencyHold()
    {
        if (GetBaseConnectionString() is not { } baseConn)
        {
            return;
        }

        await using var db = await CreatePrivateDatabaseAsync(baseConn);

        await using var worker = await StartSdkWorkerAsync("jobs-worker", registry =>
        {
            registry.AddRawJobHandler("echo-job", 1, (_, input, _) => ValueTask.FromResult(input.Clone()));
        });
        await using var server = await StartServerHostAsync(db.ConnectionString, defaultWorkerUri: worker.BaseUri);

        using var http = CreateHttp2Client(server.BaseUri, "tenant-fence");

        var job1 = await http.PostAsync(
            "/bifrost/v1/jobs:start",
            JsonContent(new ServerJobStartRequest
            {
                JobName = "echo-job",
                JobVersion = 1,
                OperationKey = "op-idem-1",
                Input = new { v = 100 },
            }));
        await Assert.That(job1.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
        var rec1 = (await JsonSerializer.DeserializeAsync<ServerJobStatusReceipt>(await job1.Content.ReadAsStreamAsync(), WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");

        var job1Replay = await http.PostAsync(
            "/bifrost/v1/jobs:start",
            JsonContent(new ServerJobStartRequest
            {
                JobName = "echo-job",
                JobVersion = 1,
                OperationKey = "op-idem-1",
                Input = new { v = 100 },
            }));
        await Assert.That(job1Replay.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
        var rec1Replay = (await JsonSerializer.DeserializeAsync<ServerJobStatusReceipt>(await job1Replay.Content.ReadAsStreamAsync(), WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(rec1Replay.InvocationId).IsEqualTo(rec1.InvocationId);

        var job1Conflict = await http.PostAsync(
            "/bifrost/v1/jobs:start",
            JsonContent(new ServerJobStartRequest
            {
                JobName = "echo-job",
                JobVersion = 1,
                OperationKey = "op-idem-1",
                Input = new { v = 999 },
            }));
        await Assert.That(job1Conflict.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        var sharedAdmission = new BifrostServerSharedDatabaseAdmission(defaultPool: "unprovisioned-pool");
        await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            var poolEx = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                _ = await sharedAdmission.AdmitJobAsync(
                    tx,
                    "tenant-fence",
                    new ServerJobStartRequest
                    {
                        JobName = "echo-job",
                        JobVersion = 1,
                        OperationKey = "op-bad-pool",
                        Input = new { v = 1 },
                    });
            });
            await Assert.That(poolEx!.Message).Contains("unprovisioned-pool");
            await Assert.That(poolEx.InnerException).IsTypeOf<PostgresException>();
            await tx.RollbackAsync();
        }

        Guid invA = Guid.CreateVersion7();
        Guid workA = Guid.CreateVersion7();
        Guid leaseA = Guid.CreateVersion7();
        await SeedAllocatorLeaseAsync(db.ConnectionString, "tenant-fence", "scope-a", 1, invA, workA, leaseA);

        var codec = server.App.Services.GetRequiredService<ServerLeaseTokenCodec>();
        string tokenA = codec.Mint(new ScopedLeaseTokenClaims
        {
            Tenant = "tenant-fence",
            Scope = "scope-a",
            EffectScope = "effect-scope-a",
            InvocationId = invA,
            WorkId = workA,
            LeaseId = leaseA,
            Generation = 1,
            ExpiresAtUtc = DateTimeOffset.UtcNow.AddMinutes(5),
        });

        var wrongScopeMemo = await http.PostAsync(
            "/bifrost/v1/memos:write",
            JsonContent(new ServerMemoWriteRequest
            {
                Tenant = "tenant-fence",
                InvocationId = invA,
                WorkId = workA,
                EffectScope = "effect-scope-b",
                LeaseToken = tokenA,
                StepKey = "forged-cross-visit",
                Value = new { hacked = true },
            }));
        await Assert.That(wrongScopeMemo.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        var stepStore = server.App.Services.GetRequiredService<ServerStepStore>();
        string digest1 = ServerStepStore.ComputePrefixedSha256(MakePayload(new { charge = 10 }));
        string digest2 = ServerStepStore.ComputePrefixedSha256(MakePayload(new { charge = 20 }));

        var firstPermit = await stepStore.AuthorizeEffectAsync(new EffectAuthorizeRequestV1
        {
            ProtocolVersion = "1.0",
            Tenant = "tenant-fence",
            InvocationId = invA.ToString("D"),
            WorkId = workA.ToString("D"),
            EffectScope = "effect-scope-a",
            LeaseToken = tokenA,
            EffectKey = "stripe:charge:reopen-test",
            Resource = "stripe.charges",
            PayloadDigest = digest1,
        });
        await Assert.That(firstPermit.Status).IsEqualTo(LeaseFenceStatus.Applied);
        await Assert.That((firstPermit.Response ?? throw new InvalidOperationException("Expected non-null value.")).Disposition).IsEqualTo(EffectPermitDispositionV1.Granted);

        var mismatchPermit = await stepStore.AuthorizeEffectAsync(new EffectAuthorizeRequestV1
        {
            ProtocolVersion = "1.0",
            Tenant = "tenant-fence",
            InvocationId = invA.ToString("D"),
            WorkId = workA.ToString("D"),
            EffectScope = "effect-scope-a",
            LeaseToken = tokenA,
            EffectKey = "stripe:charge:reopen-test",
            Resource = "stripe.charges",
            PayloadDigest = digest2,
        });
        await Assert.That(TestValue.Required(mismatchPermit.Response).Disposition).IsEqualTo(EffectPermitDispositionV1.QuarantinedReviewRequired);
        await Assert.That(await stepStore.HasUnconfirmedExternalEffectsAsync("tenant-fence", invA, workA)).IsTrue();

        await using (var verifyConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var verifyConn = verifyConnScope.Connection;
            await using var reviewCountCmd = new NpgsqlCommand(
                "SELECT count(*) FROM bifrost_effects.review_case WHERE tenant = 'tenant-fence' AND invocation_id = $1 AND observation = 1",
                verifyConn);
            PgParamBuilder.For(reviewCountCmd.Parameters).Uuid(invA);
            long reviewCount = (long)((await reviewCountCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(reviewCount).IsEqualTo(1L);
        }

        var abortedOriginal = await stepStore.ObserveEffectAsync(new EffectObserveRequestV1
        {
            ProtocolVersion = "1.0",
            Tenant = "tenant-fence",
            InvocationId = invA.ToString("D"),
            WorkId = workA.ToString("D"),
            EffectScope = "effect-scope-a",
            LeaseToken = tokenA,
            PermitId = firstPermit.Response.PermitId,
            EffectKey = "stripe:charge:reopen-test",
            Outcome = EffectObservationDispositionV1.Aborted,
            Reason = "aborted before network send",
        });
        await Assert.That(abortedOriginal.Status).IsEqualTo(LeaseFenceStatus.Applied);

        Guid invB = Guid.CreateVersion7();
        Guid workB = Guid.CreateVersion7();
        Guid leaseB = Guid.CreateVersion7();
        await SeedAllocatorLeaseAsync(db.ConnectionString, "tenant-fence", "scope-a", 2, invB, workB, leaseB);
        string tokenB = codec.Mint(new ScopedLeaseTokenClaims
        {
            Tenant = "tenant-fence",
            Scope = "scope-a",
            EffectScope = "effect-scope-a",
            InvocationId = invB,
            WorkId = workB,
            LeaseId = leaseB,
            Generation = 2,
            ExpiresAtUtc = DateTimeOffset.UtcNow.AddMinutes(5),
        });

        var reopenedPermit = await stepStore.AuthorizeEffectAsync(new EffectAuthorizeRequestV1
        {
            ProtocolVersion = "1.0",
            Tenant = "tenant-fence",
            InvocationId = invB.ToString("D"),
            WorkId = workB.ToString("D"),
            EffectScope = "effect-scope-a",
            LeaseToken = tokenB,
            EffectKey = "stripe:charge:reopen-test",
            Resource = "stripe.charges",
            PayloadDigest = digest1,
        });
        await Assert.That(reopenedPermit.Status).IsEqualTo(LeaseFenceStatus.Applied);
        await Assert.That(TestValue.Required(reopenedPermit.Response).Disposition).IsEqualTo(EffectPermitDispositionV1.Granted);

        var observedReopened = await stepStore.ObserveEffectAsync(new EffectObserveRequestV1
        {
            ProtocolVersion = "1.0",
            Tenant = "tenant-fence",
            InvocationId = invB.ToString("D"),
            WorkId = workB.ToString("D"),
            EffectScope = "effect-scope-a",
            LeaseToken = tokenB,
            PermitId = reopenedPermit.Response.PermitId,
            EffectKey = "stripe:charge:reopen-test",
            Outcome = EffectObservationDispositionV1.Applied,
            Observation = new { chargeId = "ch_reopened_ok" },
        });
        await Assert.That(observedReopened.Status).IsEqualTo(LeaseFenceStatus.Applied);
        await Assert.That(TestValue.Required(observedReopened.Response).Acknowledged).IsTrue();
        await Assert.That(await stepStore.HasUnconfirmedExternalEffectsAsync("tenant-fence", invB, workB)).IsFalse();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task StandaloneBatchedCompletionsFenceUnconfirmedExternalEffectPermitsToReviewRequiredAcrossFifoAndRelaxedPools(bool keyedRelaxedPool)
    {
        if (GetBaseConnectionString() is not { } baseConn)
        {
            return;
        }

        await using var db = await CreatePrivateDatabaseAsync(baseConn);
        Uri? callbackBaseUri = null;
        using var callbackClient = new HttpClient(new SocketsHttpHandler { EnableMultipleHttp2Connections = true }, disposeHandler: true)
        {
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };

        var workerBuilder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        workerBuilder.Logging.ClearProviders();
        workerBuilder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0, l => l.Protocols = HttpProtocols.Http2));
        await using var workerApp = workerBuilder.Build();
        workerApp.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
        {
            var req = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");
            JsonElement input = ToElement(req.Input);
            string mode = input.GetProperty("mode").GetString()!;
            Uri serverUri = Volatile.Read(ref callbackBaseUri) ?? throw new InvalidOperationException("Expected non-null value.");

            if (!string.Equals(mode, "none", StringComparison.Ordinal))
            {
                string digest = ServerStepStore.ComputePrefixedSha256(MakePayload(new { op = req.OperationKey }));
                using var authResp = await callbackClient.PostAsync(
                    new Uri(serverUri, "/bifrost/v1/effects:authorize"),
                    JsonContent(new EffectAuthorizeRequestV1
                    {
                        ProtocolVersion = "1.0",
                        Tenant = req.Tenant,
                        InvocationId = req.InvocationId,
                        WorkId = req.WorkId,
                        EffectScope = req.EffectScope,
                        LeaseToken = req.LeaseToken,
                        EffectKey = "stripe:charge:" + req.OperationKey,
                        Resource = "stripe.charges",
                        PayloadDigest = digest,
                    }),
                    http.RequestAborted);
                authResp.EnsureSuccessStatusCode();
                var authBody = (await JsonSerializer.DeserializeAsync<EffectAuthorizeResponseV1>(
                    await authResp.Content.ReadAsStreamAsync(http.RequestAborted),
                    WireOptions,
                    http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");

                if (string.Equals(mode, "confirmed", StringComparison.Ordinal))
                {
                    using var obsResp = await callbackClient.PostAsync(
                        new Uri(serverUri, "/bifrost/v1/effects:observe"),
                        JsonContent(new EffectObserveRequestV1
                        {
                            ProtocolVersion = "1.0",
                            Tenant = req.Tenant,
                            InvocationId = req.InvocationId,
                            WorkId = req.WorkId,
                            EffectScope = req.EffectScope,
                            LeaseToken = req.LeaseToken,
                            PermitId = authBody.PermitId,
                            EffectKey = "stripe:charge:" + req.OperationKey,
                            Outcome = EffectObservationDispositionV1.Applied,
                            Observation = new { chargeId = "ch_" + req.OperationKey },
                        }),
                        http.RequestAborted);
                    obsResp.EnsureSuccessStatusCode();
                }
            }

            http.Response.StatusCode = StatusCodes.Status200OK;
            http.Response.ContentType = "application/x-ndjson";
            JsonElement resultPayload = string.Equals(mode, "none", StringComparison.Ordinal)
                ? MakePayload(new { })
                : MakePayload(new { settledMode = mode });
            string line = JsonSerializer.Serialize<StepStreamFrameV1>(
                new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = resultPayload,
                    ResultSchemaId = "jobs.effect.test",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(resultPayload),
                },
                WireOptions) + "\n";
            await http.Response.WriteAsync(line, http.RequestAborted);
            await http.Response.Body.FlushAsync(http.RequestAborted);
        });
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(workerApp);
        Uri workerUri = new(workerApp.Urls.First());

        var srvBuilder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        srvBuilder.Logging.ClearProviders();
        srvBuilder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0, l => l.Protocols = HttpProtocols.Http2));
        srvBuilder.Services.AddBifrostServer(db.ConnectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultHandlerBaseUri = workerUri;
            opts.DefaultPoolCapacity = 16;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });

        if (keyedRelaxedPool)
        {
            await using (var initConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
            {
                var initConn = initConnScope.Connection;
                await using var initTx = await initConn.BeginTransactionAsync();
                await new PostgresAllocator().InitializeAsync(initTx);
                await using var seedPool = new NpgsqlCommand(
                    """
                    INSERT INTO bifrost_allocation.pool
                        (pool, workflow_capacity, workflow_tenant_capacity, fairness_pending, fairness_concurrency, relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes)
                    VALUES ('default', 131072, 131072, 131072, 4, 1, 4, true, 16)
                    """,
                    initConn,
                    initTx);
                await seedPool.ExecuteNonQueryAsync();
                await FencedCommit.CommitOnceAsync(initTx);
            }

            var limits = new AllocationLimits
            {
                Pool = 8,
                PerTenant = 8,
                FairnessKey = new() { Pending = 131072, Concurrency = 4 },
                RelaxedPriority = new(4, 16),
            };
            var existing = srvBuilder.Services.Single(d => d.ServiceType == typeof(PostgresWorkDispatcher) && Equals(d.ServiceKey, "default"));
            srvBuilder.Services.Remove(existing);
            srvBuilder.Services.AddKeyedSingleton("default", (provider, _) =>
            {
                return ResolveCreateCommittedPoolDispatcher(limits, provider);
            });
        }

        await using var serverApp = srvBuilder.Build();
        serverApp.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(serverApp);
        try
        {
            Uri srvUri = new(serverApp.Urls.First());
            Volatile.Write(ref callbackBaseUri, srvUri);
            var dispatcher = serverApp.Services.GetRequiredKeyedService<PostgresWorkDispatcher>("default");
            using var http = CreateHttp2Client(srvUri, "tenant-permit-batch");

            Guid singleUnconfirmedId;
            using (var singleResp = await http.PostAsync(
                "/bifrost/v1/jobs:start",
                JsonContent(new ServerJobStartRequest
                {
                    JobName = "permit-job",
                    JobVersion = 1,
                    OperationKey = "single-unconfirmed",
                    FairnessKey = keyedRelaxedPool ? "k0" : null,
                    Input = new { mode = "unconfirmed" },
                })))
            {
                await Assert.That(singleResp.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
                var receipt = (await JsonSerializer.DeserializeAsync<ServerJobStatusReceipt>(
                    await singleResp.Content.ReadAsStreamAsync(),
                    WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
                singleUnconfirmedId = receipt.InvocationId;
            }

            await WaitForDispatcherCompletedCountAsync(dispatcher, 1, TimeSpan.FromSeconds(15));

            using (var singleStatusResp = await http.GetAsync($"/bifrost/v1/jobs/{singleUnconfirmedId:D}"))
            {
                await Assert.That(singleStatusResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
                var status = (await JsonSerializer.DeserializeAsync<ServerJobStatusReceipt>(
                    await singleStatusResp.Content.ReadAsStreamAsync(),
                    WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
                await Assert.That(status.Status).IsEqualTo("ReviewRequired");
                await Assert.That(status.Reason).IsEqualTo("UnconfirmedExternalEffectPermit");
                await Assert.That(status.Result).IsNull();
            }

            const int batchCount = 36;
            var batchRequests = new ServerJobStartRequest[batchCount];
            for (int i = 0; i < batchCount; i++)
            {
                string mode = (i % 3) switch
                {
                    0 => "none",
                    1 => "confirmed",
                    _ => "unconfirmed",
                };
                batchRequests[i] = new ServerJobStartRequest
                {
                    JobName = "permit-job",
                    JobVersion = 1,
                    OperationKey = $"batch-permit-{i}",
                    FairnessKey = keyedRelaxedPool ? $"k{i % 4}" : null,
                    Input = new { mode },
                };
            }

            Guid[] batchIds;
            using (var batchResp = await http.PostAsync("/bifrost/v1/jobs:start-batch", JsonContent(batchRequests)))
            {
                await Assert.That(batchResp.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
                using var batchDoc = await JsonDocument.ParseAsync(await batchResp.Content.ReadAsStreamAsync());
                ProcessSelect(batchDoc, out batchIds);
                await Assert.That(batchIds.Length).IsEqualTo(batchCount);
            }

            await WaitForDispatcherCompletedCountAsync(dispatcher, 1 + batchCount, TimeSpan.FromSeconds(30));

            for (int i = 0; i < batchCount; i++)
            {
                await ProcessBatchCountAsync(http, batchIds, i);
            }

            await using var verifyConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
            var verifyConn = verifyConnScope.Connection;
            await using var verifyCmd = new NpgsqlCommand(
                """
                SELECT (SELECT count(*)::int FROM bifrost_allocation.intent WHERE tenant = 'tenant-permit-batch' AND outcome_kind = 4 AND result_reference IS NULL AND outcome_reason = 'UnconfirmedExternalEffectPermit'),
                       (SELECT count(*)::int FROM bifrost_allocation.intent WHERE tenant = 'tenant-permit-batch' AND outcome_kind = 1),
                       coalesce((SELECT sum(active_count)::int FROM bifrost_allocation.pool WHERE pool = 'default'), 0),
                       coalesce((SELECT sum(active_count)::int FROM bifrost_allocation.pool_tenant_active WHERE pool = 'default'), 0),
                       coalesce((SELECT sum(active_count)::int FROM bifrost_allocation.pool_shard WHERE pool = 'default'), 0),
                       coalesce((SELECT sum(active_count)::int FROM bifrost_allocation.pool_shard_key WHERE pool = 'default'), 0),
                       (SELECT count(*)::int FROM bifrost_allocation.shard_held_work WHERE pool = 'default'),
                       (SELECT count(*)::int FROM bifrost_allocation.pool_shard WHERE pool = 'default'),
                       (SELECT count(*)::int FROM bifrost_allocation.pool_shard_key WHERE pool = 'default'),
                       (SELECT count(*)::int FROM bifrost_allocation.intent WHERE tenant = 'tenant-permit-batch' AND outcome_kind = 1 AND result_reference IS NULL),
                       (SELECT count(*)::int FROM bifrost_allocation.intent WHERE tenant = 'tenant-permit-batch' AND outcome_kind = 1 AND result_reference IS NOT NULL)
                """,
                verifyConn);
            await using var vr = await verifyCmd.ExecuteReaderAsync();
            await Assert.That(await vr.ReadAsync()).IsTrue();
            await Assert.That(vr.GetInt32(0)).IsEqualTo(13);
            await Assert.That(vr.GetInt32(1)).IsEqualTo(24);
            await Assert.That(vr.GetInt32(2)).IsEqualTo(0);
            await Assert.That(vr.GetInt32(3)).IsEqualTo(0);
            await Assert.That(vr.GetInt32(4)).IsEqualTo(0);
            await Assert.That(vr.GetInt32(5)).IsEqualTo(0);
            await Assert.That(vr.GetInt32(6)).IsEqualTo(0);
            await Assert.That(vr.GetInt32(7)).IsEqualTo(keyedRelaxedPool ? 2 : 0);
            await Assert.That(vr.GetInt32(8)).IsEqualTo(keyedRelaxedPool ? 8 : 0);
            await Assert.That(vr.GetInt32(9)).IsEqualTo(12);
            await Assert.That(vr.GetInt32(10)).IsEqualTo(12);
        }
        finally
        {
            await serverApp.StopAsync();
            await workerApp.StopAsync();
        }

        static PostgresWorkDispatcher ResolveCreateCommittedPoolDispatcher(AllocationLimits limits, IServiceProvider provider)
        {
            var scopeFactory = provider.GetRequiredService<IServiceScopeFactory>();
            return ServerWorkflowRuntime.CreateCommittedPoolDispatcher(
                provider.GetRequiredService<NpgsqlDataSource>(),
                "default",
                limits,
                async (grant, ct) =>
                {
                    await using var scope = scopeFactory.CreateAsyncScope();
                    return await scope.ServiceProvider.GetRequiredService<ServerWorkflowRuntime>().ExecuteDispatchedGrantAsync(grant, ct);
                },
                new PostgresWorkDispatcherOptions
                {
                    WorkerCount = 8,
                    PrefetchPerWorker = 1,
                    MaxShardSessions = 2,
                    CompletionBatchSize = 8,
                    LeaseDuration = TimeSpan.FromSeconds(30),
                    WakeNotifier = provider.GetRequiredService<IPoolWakeNotifier>(),
                });
        }

        static void ProcessSelect(JsonDocument batchDoc, out Guid[] batchIds)
        {
            batchIds = batchDoc.RootElement.GetProperty("workIds").EnumerateArray().Select(e => e.GetGuid()).ToArray();
        }

        static async ValueTask ProcessBatchCountAsync(HttpClient http, Guid[] batchIds, int i)
        {
            using var stResp = await http.GetAsync($"/bifrost/v1/jobs/{batchIds[i]:D}");
            await Assert.That(stResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            var st = (await JsonSerializer.DeserializeAsync<ServerJobStatusReceipt>(
                await stResp.Content.ReadAsStreamAsync(),
                WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
            int kindMod = i % 3;
            if (kindMod == 2)
            {
                await Assert.That(st.Status).IsEqualTo("ReviewRequired");
                await Assert.That(st.Reason).IsEqualTo("UnconfirmedExternalEffectPermit");
                await Assert.That(st.Result).IsNull();
            }
            else if (kindMod == 0)
            {
                await Assert.That(st.Status).IsEqualTo("Succeeded");
                await Assert.That(st.Reason).IsNull();
                await Assert.That(st.Result is JsonElement { ValueKind: JsonValueKind.Object } noneEl && !noneEl.EnumerateObject().MoveNext()).IsTrue();
            }
            else
            {
                await Assert.That(st.Status).IsEqualTo("Succeeded");
                await Assert.That(st.Reason).IsNull();
                await Assert.That(st.Result is JsonElement { ValueKind: JsonValueKind.Object } confEl &&
                    confEl.TryGetProperty("settledMode", out var sm) &&
                    string.Equals(sm.GetString(), "confirmed", StringComparison.Ordinal)).IsTrue();
            }
        }
    }

    private static async Task WaitForDispatcherCompletedCountAsync(PostgresWorkDispatcher dispatcher, long targetCount, TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        _ = await ServerWorkflowRuntime.WaitForDispatcherCompletedCountAsync(dispatcher, targetCount, cts.Token);
    }

    private static string? GetBaseConnectionString() =>
        Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is { Length: > 0 } conn ? conn : null;

    private static CompiledService BuildSingleStepCompiledService(string workflowName) =>
        ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: workflowName + "-svc",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey(workflowName, 1),
                    "orders.state",
                    "step-1",
                    [
                        new NodeDefinition(
                            "step-1",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                            Function: new BindingReference("orders.fn", ["orders.state"], "orders.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        }).Service ?? throw new InvalidOperationException("Expected non-null value.");

    private static JsonElement MakePayload<T>(T value) =>
        JsonSerializer.SerializeToElement(value, WireOptions);

    private static JsonElement ToElement(object? raw) =>
        raw is JsonElement el ? el : JsonSerializer.SerializeToElement(raw, WireOptions);

    private static StateEnvelopeV1 MakeEnvelope(string schemaId, int version, JsonElement payload) =>
        new()
        {
            SchemaId = schemaId,
            SchemaVersion = version,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };

    private static ByteArrayContent JsonContent<T>(T value)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(value, WireOptions);
        var content = new ByteArrayContent(bytes);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return content;
    }

    private static HttpClient CreateHttp2Client(Uri baseUri, string? tenant = null)
    {
        var client = new HttpClient(new SocketsHttpHandler { EnableMultipleHttp2Connections = true }, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        if (tenant is not null)
        {
            client.DefaultRequestHeaders.Add("X-Bifrost-Tenant", tenant);
        }

        return client;
    }

    private static async Task SeedAllocatorLeaseAsync(
        string connectionString,
        string tenant,
        string scope,
        long generation,
        Guid invocationId,
        Guid workId,
        Guid leaseId)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var conn = connScope.Connection;
        await using (var genCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ($1, $2, $3)
            ON CONFLICT (tenant, scope) DO UPDATE SET generation = EXCLUDED.generation
            """,
            conn))
        {
            PgParamBuilder.For(genCmd.Parameters)
                .Text(tenant)
                .Text(scope)
                .BigInt(generation);
            await genCmd.ExecuteNonQueryAsync();
        }

        await using var intentCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id
            )
            VALUES (
                $1, $2, $3, $4, 'default', $5, $6, '{}',
                clock_timestamp() + interval '1 hour', $7, clock_timestamp(), $8, clock_timestamp() + interval '5 minutes', true, true, $8
            )
            """,
            conn);
        PgParamBuilder.For(intentCmd.Parameters)
            .Text(tenant)
            .Uuid(invocationId)
            .Text(scope)
            .BigInt(generation)
            .Text("op-" + invocationId.ToString("N"))
            .Bytea(new byte[32])
            .Uuid(workId)
            .Uuid(leaseId);
        await intentCmd.ExecuteNonQueryAsync();
    }

    private static async Task<RunningApp> StartSdkWorkerAsync(string deploymentName, Action<BifrostHandlerRegistry> configure)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostHandlerSdk(opts => opts.DeploymentName = deploymentName, configure);
        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<RunningApp> StartServerHostAsync(
        string connectionString,
        Uri? defaultWorkerUri = null,
        string routePrefix = "/bifrost/v1")
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultHandlerBaseUri = defaultWorkerUri;
            opts.DefaultPoolCapacity = 16;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });
        var app = builder.Build();
        app.MapBifrostServer(routePrefix);
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<PrivateDb> CreatePrivateDatabaseAsync(string baseConn)
    {
        string dbName = $"bifrost_srv_rem_{Guid.NewGuid():N}";
        await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn))
        {
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), conn);
            await cmd.ExecuteNonQueryAsync();
        }

        var csb = new NpgsqlConnectionStringBuilder(baseConn) { Database = dbName };
        return new PrivateDb(baseConn, dbName, csb.ConnectionString);
    }

    private sealed class MultiIdentityAuthHandler(
        IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger,
        UrlEncoder encoder) : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            string? auth = this.Request.Headers.Authorization.ToString();
            if (string.IsNullOrWhiteSpace(auth) || !auth.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            string token = auth["Bearer ".Length..].Trim();
            if (string.Equals(token, "secondary-unauthenticated-claim", StringComparison.Ordinal))
            {
                var primaryAuthenticatedNoTenant = new ClaimsIdentity([new Claim(ClaimTypes.Name, "alice")], "MultiIdentityTest");
                var secondaryUnauthenticatedWithTenant = new ClaimsIdentity([new Claim("bifrost:tenant", "tenant-clean")]);
                var principal = new ClaimsPrincipal([primaryAuthenticatedNoTenant, secondaryUnauthenticatedWithTenant]);
                return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(principal, "MultiIdentityTest")));
            }

            if (token.StartsWith("primary-tenant:", StringComparison.Ordinal))
            {
                string tenant = token["primary-tenant:".Length..];
                var primary = new ClaimsIdentity(
                    [new Claim(ClaimTypes.Name, "bob"), new Claim("bifrost:tenant", tenant)],
                    "MultiIdentityTest");
                return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(primary), "MultiIdentityTest")));
            }

            return Task.FromResult(AuthenticateResult.Fail("Invalid token"));
        }
    }

    private sealed record RunningApp(WebApplication App, Uri BaseUri) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await this.App.StopAsync();
            await this.App.DisposeAsync();
        }
    }

    private sealed class PrivateDb(string adminConn, string dbName, string connectionString) : IAsyncDisposable
    {
        public string ConnectionString => connectionString;

        public async ValueTask DisposeAsync()
        {
            WorkflowConnectionScope.ClearPool(connectionString);

            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminConn);
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(dbName)} WITH (FORCE)", conn);
            await cmd.ExecuteNonQueryAsync();
        }
    }
}
