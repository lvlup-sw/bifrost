// =============================================================================
// <copyright file="ServerTransportAuthAndFencingTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Inspector;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Bifrost.Server.Tests;

public sealed partial class ServerTransportAuthAndFencingTests
{
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    [Test]
    public async Task SignedTransportMtlsTenantClaimsInspectorIsolationAndScopedLeaseTokensFailClosed()
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(baseConn), "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");

        await using var db = await PrivateDatabase.CreateAsync(baseConn!);
        byte[] sharedTransportKey = RandomNumberGenerator.GetBytes(32);
        byte[] wrongTransportKey = RandomNumberGenerator.GetBytes(32);
        byte[] leaseSigningKey = RandomNumberGenerator.GetBytes(32);

        using var validClientCert = CreateSelfSignedCertificate("CN=bifrost-trusted-peer", TimeSpan.FromMinutes(-5), TimeSpan.FromHours(2));
        using var untrustedClientCert = CreateSelfSignedCertificate("CN=bifrost-untrusted-peer", TimeSpan.FromMinutes(-5), TimeSpan.FromHours(2));
        using var expiredClientCert = CreateSelfSignedCertificate("CN=bifrost-trusted-peer", TimeSpan.FromHours(-3), TimeSpan.FromHours(-1));

        var nowUtc = DateTimeOffset.UtcNow;
        var allowedThumbs = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { validClientCert.Thumbprint };
        await Assert.That(BifrostHandlerTransportSecurity.VerifyClientCertificate(null, nowUtc, allowedThumbs))
            .IsEqualTo(TransportAuthVerdict.Unauthorized);
        await Assert.That(BifrostHandlerTransportSecurity.VerifyClientCertificate(expiredClientCert, nowUtc, allowedThumbs))
            .IsEqualTo(TransportAuthVerdict.Unauthorized);
        await Assert.That(BifrostHandlerTransportSecurity.VerifyClientCertificate(untrustedClientCert, nowUtc, allowedThumbs))
            .IsEqualTo(TransportAuthVerdict.Forbidden);
        await Assert.That(BifrostHandlerTransportSecurity.VerifyClientCertificate(validClientCert, nowUtc, allowedThumbs))
            .IsEqualTo(TransportAuthVerdict.Allowed);

        var compiledService = BuildCompiledService("secure-flow");
        string serviceJson = compiledService.PortableJson;

        var activeStepEntered = new TaskCompletionSource<(string LeaseToken, string EffectScope, Guid InvocationId, Guid WorkId)>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseActiveStep = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var worker = await StartSignedSdkWorkerAsync(
            "secure-worker-v1",
            sharedTransportKey,
            registry =>
            {
                registry
                    .AddPortableServiceJson(serviceJson)
                    .AddWorkflowEvaluator("secure-flow", 1, "secure.state", 1, (item, _) =>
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
                                    NextNode = "secure-step",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = new StagedDispatchIntentV1
                                    {
                                        JobName = "secure-job",
                                        JobVersion = 1,
                                        Request = new { check = true },
                                        RequestSchemaId = "secure.req",
                                        OperationKey = "op-sec-1",
                                        DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                    },
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                    })
                    .AddRawJobHandler("secure-job", 1, async (ctx, _, ct) =>
                    {
                        string memo = await ctx.RunAsync(
                            "signed-memo-step",
                            _ => ValueTask.FromResult("memo-verified"),
                            cancellationToken: ct);
                        activeStepEntered.TrySetResult((
                            ctx.LeaseToken,
                            ctx.EffectScope,
                            Guid.Parse(ctx.InvocationId),
                            Guid.Parse(ctx.WorkId)));
                        await releaseActiveStep.Task.WaitAsync(ct);

                        var doneState = MakeEnvelope(
                            "secure.state",
                            1,
                            JsonSerializer.SerializeToElement(new { memo, completed = true }, WireOptions));
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = (ctx.ContinuationContext ?? throw new InvalidOperationException("Expected non-null value.")).ExpectedRunRevision,
                            NextState = doneState,
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        });
                        return JsonSerializer.SerializeToElement(new { ok = true }, WireOptions);
                    });
            });

        await using var server = await StartAuthenticatedServerWithInspectorAsync(
            db.ConnectionString,
            compiledService,
            leaseSigningKey,
            sharedTransportKey);
        worker.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = server.BaseUri;

        using var unsignedWorkerHttp = CreateRawHttp2Client(worker.BaseUri);
        var unsignedDiscovery = await unsignedWorkerHttp.GetAsync("/bifrost/v1/discovery");
        await Assert.That(unsignedDiscovery.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

        using var wrongKeyWorkerHttp = CreateSignedHttp2Client(worker.BaseUri, wrongTransportKey);
        var wrongKeyDiscovery = await wrongKeyWorkerHttp.GetAsync("/bifrost/v1/discovery");
        await Assert.That(wrongKeyDiscovery.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

        long expiredTs = DateTimeOffset.UtcNow.AddMinutes(-15).ToUnixTimeSeconds();
        string expiredSig = BifrostHandlerTransportSecurity.ComputeSignature(
            sharedTransportKey,
            expiredTs,
            "GET",
            "/bifrost/v1/discovery",
            []);
        using (var replayReq = new HttpRequestMessage(HttpMethod.Get, "/bifrost/v1/discovery")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
        })
        {
            replayReq.Headers.TryAddWithoutValidation(BifrostHandlerTransportSecurity.TimestampHeaderName, expiredTs.ToString(CultureInfo.InvariantCulture));
            replayReq.Headers.TryAddWithoutValidation(BifrostHandlerTransportSecurity.SignatureHeaderName, expiredSig);
            using var replayResp = await unsignedWorkerHttp.SendAsync(replayReq);
            await Assert.That(replayResp.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);
        }

        using var unauthServerHttp = CreateRawHttp2Client(server.BaseUri);
        unauthServerHttp.DefaultRequestHeaders.Add("X-Bifrost-Tenant", "tenant-alpha");
        var unauthStart = await unauthServerHttp.PostAsync(
            "/bifrost/v1/jobs:start",
            JsonContent(new ServerJobStartRequest { JobName = "secure-job", JobVersion = 1, OperationKey = "op-unauth" }));
        await Assert.That(unauthStart.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

        var unauthInspector = await unauthServerHttp.GetAsync("/bifrost/api/workflows");
        await Assert.That(unauthInspector.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

        using var missingTenantClaimHttp = CreateRawHttp2Client(server.BaseUri);
        missingTenantClaimHttp.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "notenant");
        var noTenantStart = await missingTenantClaimHttp.GetAsync("/bifrost/v1/deployments");
        await Assert.That(noTenantStart.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        var noTenantInspector = await missingTenantClaimHttp.GetAsync("/bifrost/api/workflows");
        await Assert.That(noTenantInspector.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        using var spoofHeaderHttp = CreateRawHttp2Client(server.BaseUri);
        spoofHeaderHttp.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "tenant:tenant-alpha");
        spoofHeaderHttp.DefaultRequestHeaders.Add("X-Bifrost-Tenant", "tenant-beta");
        var spoofServerResp = await spoofHeaderHttp.GetAsync("/bifrost/v1/deployments");
        await Assert.That(spoofServerResp.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        var spoofInspectorResp = await spoofHeaderHttp.GetAsync("/bifrost/api/pools");
        await Assert.That(spoofInspectorResp.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        using var alphaHttp = CreateBearerHttp2Client(server.BaseUri, "tenant-alpha");
        using var betaHttp = CreateBearerHttp2Client(server.BaseUri, "tenant-beta");

        var regAlpha = await alphaHttp.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "dep-secure-alpha",
                BaseUri = worker.BaseUri,
            }));
        await Assert.That(regAlpha.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var regBeta = await betaHttp.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "dep-secure-beta",
                BaseUri = worker.BaseUri,
            }));
        await Assert.That(regBeta.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var startAlpha = await alphaHttp.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "secure-flow",
                WorkflowVersion = 1,
                Scope = "alpha-run-1",
                InitialState = MakeEnvelope("secure.state", 1, JsonSerializer.SerializeToElement(new { owner = "alpha" }, WireOptions)),
            }));
        await Assert.That(startAlpha.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var (liveLeaseToken, liveEffectScope, liveInvId, liveWorkId) = await activeStepEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        var crossTenantQuery = await betaHttp.GetAsync("/bifrost/v1/workflows/secure-flow/1:query?scope=alpha-run-1");
        await Assert.That(crossTenantQuery.StatusCode).IsEqualTo(HttpStatusCode.NotFound);

        var alphaInspectorWfs = await alphaHttp.GetAsync("/bifrost/api/workflows");
        await Assert.That(alphaInspectorWfs.StatusCode).IsEqualTo(HttpStatusCode.OK);
        string alphaWfBody = await alphaInspectorWfs.Content.ReadAsStringAsync();
        await Assert.That(alphaWfBody).Contains("alpha-run-1");

        var betaInspectorWfs = await betaHttp.GetAsync("/bifrost/api/workflows");
        await Assert.That(betaInspectorWfs.StatusCode).IsEqualTo(HttpStatusCode.OK);
        string betaWfBody = await betaInspectorWfs.Content.ReadAsStringAsync();
        await Assert.That(betaWfBody).DoesNotContain("alpha-run-1");

        var unsignedCallbackResp = await unauthServerHttp.PostAsync(
            "/bifrost/v1/memos:write",
            JsonContent(new ServerMemoWriteRequest
            {
                Tenant = "tenant-alpha",
                EffectScope = liveEffectScope,
                LeaseToken = liveLeaseToken,
                StepKey = "unsigned-transport-cb",
                Value = new { bad = true },
            }));
        await Assert.That(unsignedCallbackResp.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

        using var signedCallbackHttp = CreateSignedHttp2Client(server.BaseUri, sharedTransportKey);

        var forgedLeaseResp = await signedCallbackHttp.PostAsync(
            "/bifrost/v1/memos:write",
            JsonContent(new ServerMemoWriteRequest
            {
                Tenant = "tenant-alpha",
                EffectScope = liveEffectScope,
                LeaseToken = liveLeaseToken + "forged",
                StepKey = "forged-lease-cb",
                Value = new { bad = true },
            }));
        await Assert.That(forgedLeaseResp.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

        var crossTenantLeaseResp = await signedCallbackHttp.PostAsync(
            "/bifrost/v1/memos:write",
            JsonContent(new ServerMemoWriteRequest
            {
                Tenant = "tenant-beta",
                EffectScope = liveEffectScope,
                LeaseToken = liveLeaseToken,
                StepKey = "cross-tenant-cb",
                Value = new { bad = true },
            }));
        await Assert.That(crossTenantLeaseResp.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        var crossWorkLeaseResp = await signedCallbackHttp.PostAsync(
            "/bifrost/v1/memos:write",
            JsonContent(new ServerMemoWriteRequest
            {
                Tenant = "tenant-alpha",
                InvocationId = liveInvId,
                WorkId = Guid.CreateVersion7(),
                EffectScope = liveEffectScope,
                LeaseToken = liveLeaseToken,
                StepKey = "cross-work-cb",
                Value = new { bad = true },
            }));
        await Assert.That(crossWorkLeaseResp.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        var codec = new ServerLeaseTokenCodec(leaseSigningKey);
        string expiredLeaseToken = codec.Mint(new ScopedLeaseTokenClaims
        {
            Tenant = "tenant-alpha",
            Scope = "alpha-run-1",
            EffectScope = liveEffectScope,
            InvocationId = liveInvId,
            WorkId = liveWorkId,
            LeaseId = Guid.CreateVersion7(),
            Generation = 1,
            ExpiresAtUtc = DateTimeOffset.UtcNow.AddSeconds(-5),
        });
        var expiredLeaseResp = await signedCallbackHttp.PostAsync(
            "/bifrost/v1/memos:write",
            JsonContent(new ServerMemoWriteRequest
            {
                Tenant = "tenant-alpha",
                EffectScope = liveEffectScope,
                LeaseToken = expiredLeaseToken,
                StepKey = "expired-lease-cb",
                Value = new { bad = true },
            }));
        await Assert.That(expiredLeaseResp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        string supersededGenToken = codec.Mint(new ScopedLeaseTokenClaims
        {
            Tenant = "tenant-alpha",
            Scope = "alpha-run-1",
            EffectScope = liveEffectScope,
            InvocationId = liveInvId,
            WorkId = liveWorkId,
            LeaseId = Guid.CreateVersion7(),
            Generation = 99,
            ExpiresAtUtc = DateTimeOffset.UtcNow.AddMinutes(5),
        });
        var supersededGenResp = await signedCallbackHttp.PostAsync(
            "/bifrost/v1/memos:write",
            JsonContent(new ServerMemoWriteRequest
            {
                Tenant = "tenant-alpha",
                EffectScope = liveEffectScope,
                LeaseToken = supersededGenToken,
                StepKey = "superseded-gen-cb",
                Value = new { bad = true },
            }));
        await Assert.That(supersededGenResp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        releaseActiveStep.TrySetResult(true);
        var settledResp = await alphaHttp.GetAsync("/bifrost/v1/workflows/secure-flow/1:attach?scope=alpha-run-1");
        await Assert.That(settledResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var settled = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await settledResp.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);

        await using var mtlsWorker = await StartMtlsSdkWorkerAsync("mtls-worker-v1", validClientCert);
        using var noCertClient = CreateTlsHttp2Client(mtlsWorker.BaseUri, clientCert: null);
        var noCertResp = await noCertClient.GetAsync("/bifrost/v1/discovery");
        await Assert.That(noCertResp.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

        using var wrongCertClient = CreateTlsHttp2Client(mtlsWorker.BaseUri, untrustedClientCert);
        var wrongCertResp = await wrongCertClient.GetAsync("/bifrost/v1/discovery");
        await Assert.That(wrongCertResp.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        using var validCertClient = CreateTlsHttp2Client(mtlsWorker.BaseUri, validClientCert);
        var validCertResp = await validCertClient.GetAsync("/bifrost/v1/discovery");
        await Assert.That(validCertResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RotatedStepLeaseRejectsPriorStepLeaseTokenWith409StaleLeaseWhileStepTwoIsInFlight(bool carrierLeases)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(baseConn), "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");

        await using var db = await PrivateDatabase.CreateAsync(baseConn!);
        byte[] leaseKey = RandomNumberGenerator.GetBytes(32);
        byte[] transportKey = RandomNumberGenerator.GetBytes(32);

        string? step1LeaseToken = null;
        string? step1EffectScope = null;
        string? step2LeaseToken = null;
        string? step2EffectScope = null;
        var step2Entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseStep2 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var compiled = BuildCompiledService("rotated-fence-flow");
        await using var worker = await StartSignedSdkWorkerAsync("rotated-fence-dep", transportKey, registry =>
        {
            registry
                .AddPortableServiceJson(compiled.PortableJson)
                .AddWorkflowEvaluator("rotated-fence-flow", 1, "secure.state", 1, (item, _) =>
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
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "fence-step-1",
                                    JobVersion = 1,
                                    Request = new { v = 1 },
                                    RequestSchemaId = "secure.req",
                                    OperationKey = "op-fence-s1",
                                    DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                },
                            },
                        });
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                })
                .AddJobHandler<JsonElement, JsonElement>("fence-step-1", 1, (ctx, input, _) =>
                {
                    step1LeaseToken = ctx.LeaseToken;
                    step1EffectScope = ctx.EffectScope;
                    ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = (ctx.ContinuationContext ?? throw new InvalidOperationException("Expected non-null value.")).ExpectedRunRevision,
                        NextState = MakeEnvelope("secure.state", 1, JsonSerializer.SerializeToElement(new { v = 2 }, WireOptions)),
                        NextNode = "step-2",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        NextDispatch = new StagedDispatchIntentV1
                        {
                            JobName = "fence-step-2",
                            JobVersion = 1,
                            Request = new { v = 2 },
                            RequestSchemaId = "secure.req",
                            OperationKey = "op-fence-s2",
                            DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                        },
                    });
                    return ValueTask.FromResult(input);
                })
                .AddJobHandler<JsonElement, JsonElement>("fence-step-2", 1, async (ctx, input, ct) =>
                {
                    step2LeaseToken = ctx.LeaseToken;
                    step2EffectScope = ctx.EffectScope;
                    step2Entered.TrySetResult(true);
                    await releaseStep2.Task.WaitAsync(ct);
                    ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = (ctx.ContinuationContext ?? throw new InvalidOperationException("Expected non-null value.")).ExpectedRunRevision,
                        NextState = MakeEnvelope("secure.state", 1, JsonSerializer.SerializeToElement(new { v = 3 }, WireOptions)),
                        NextNode = null,
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                    });
                    return input;
                });
        });

        await using var server = await StartAuthenticatedServerWithInspectorAsync(db.ConnectionString, compiled, leaseKey, transportKey);
        worker.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = server.BaseUri;
        server.App.Services.GetRequiredService<ServerWorkflowRuntime>().AdmitThroughAllocatorOnly = carrierLeases;

        try
        {
            using var tenantHttp = CreateBearerHttp2Client(server.BaseUri, "tenant-fence");
            var regResp = await tenantHttp.PostAsync(
                "/bifrost/v1/deployments",
                JsonContent(new ServerRegisterDeploymentRequest
                {
                    DeploymentId = "rotated-fence-dep",
                    BaseUri = worker.BaseUri,
                }));
            await Assert.That(regResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

            var startResp = await tenantHttp.PostAsync(
                "/bifrost/v1/workflows:start",
                JsonContent(new ServerWorkflowStartRequest
                {
                    WorkflowName = "rotated-fence-flow",
                    WorkflowVersion = 1,
                    Scope = "fence-run-1",
                    DeploymentId = "rotated-fence-dep",
                    InitialState = MakeEnvelope("secure.state", 1, JsonSerializer.SerializeToElement(new { v = 0 }, WireOptions)),
                }));
            await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);
            await step2Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            await using (var formConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
            {
                var formConn = formConnScope.Connection;
                await using var formCmd = new NpgsqlCommand(
                    """
                    SELECT (SELECT count(*)::int FROM bifrost_server.workflow_slot WHERE tenant = 'tenant-fence' AND scope = 'fence-run-1'),
                           (SELECT count(*)::int FROM bifrost_server.workflow_run WHERE tenant = 'tenant-fence' AND scope = 'fence-run-1' AND lease_id IS NOT NULL),
                           (SELECT count(*)::int FROM bifrost_allocation.intent WHERE tenant = 'tenant-fence' AND work_id IS NOT NULL AND outcome_kind IS NULL AND lease_id IS NOT NULL)
                    """,
                    formConn);
                await using var form = await formCmd.ExecuteReaderAsync();
                await Assert.That(await form.ReadAsync()).IsTrue();
                await Assert.That(form.GetInt32(0)).IsEqualTo(carrierLeases ? 0 : 1).Because("a kernel lease has one slot row");
                await Assert.That(form.GetInt32(1)).IsEqualTo(carrierLeases ? 0 : 1).Because("a kernel lease is on the run row");
                await Assert.That(form.GetInt32(2)).IsEqualTo(carrierLeases ? 1 : 0).Because("a carrier lease is an intent row; the step holds one form only");
            }

            using var callbackHttp = CreateSignedHttp2Client(server.BaseUri, transportKey);
            var staleStep1Resp = await callbackHttp.PostAsync(
                "/bifrost/v1/memos:write",
                JsonContent(new ServerMemoWriteRequest
                {
                    Tenant = "tenant-fence",
                    EffectScope = TestValue.Required(step1EffectScope),
                    LeaseToken = TestValue.Required(step1LeaseToken),
                    StepKey = "zombie-step1-write",
                    Value = new { zombie = true },
                }));
            await Assert.That(staleStep1Resp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

            var liveStep2Resp = await callbackHttp.PostAsync(
                "/bifrost/v1/memos:write",
                JsonContent(new ServerMemoWriteRequest
                {
                    Tenant = "tenant-fence",
                    EffectScope = TestValue.Required(step2EffectScope),
                    LeaseToken = TestValue.Required(step2LeaseToken),
                    StepKey = "valid-step2-write",
                    Value = new { ok = true },
                }));
            await Assert.That(liveStep2Resp.StatusCode).IsEqualTo(HttpStatusCode.OK);

            releaseStep2.TrySetResult(true);
            var attachResp = await tenantHttp.GetAsync("/bifrost/v1/workflows/rotated-fence-flow/1:attach?scope=fence-run-1");
            await Assert.That(attachResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            var settled = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
                await attachResp.Content.ReadAsStreamAsync(),
                WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        }
        finally
        {
            releaseStep2.TrySetResult(true);
        }
    }

    [Test]
    public async Task LeaseTokenMintAndStoredStateEnvelopeRoundTripCanonicalAndCustomDigests()
    {
        byte[] key = RandomNumberGenerator.GetBytes(32);
        var codec = new ServerLeaseTokenCodec(key);
        DateTimeOffset now = new(2026, 12, 13, 4, 0, 0, TimeSpan.Zero);
        var claims = new ScopedLeaseTokenClaims
        {
            Tenant = "tenant-token-fast",
            Scope = "wf:orders@1:ord-42",
            EffectScope = Guid.CreateVersion7().ToString("N"),
            InvocationId = Guid.CreateVersion7(),
            WorkId = Guid.CreateVersion7(),
            LeaseId = Guid.CreateVersion7(),
            Generation = 3,
            ExpiresAtUtc = now.AddMinutes(5),
        };

        string token = codec.Mint(claims);
        await Assert.That(token.StartsWith("blt1.", StringComparison.Ordinal)).IsTrue();
        await Assert.That(codec.TryValidate(token, now, out var decoded, out bool expired)).IsTrue();
        await Assert.That(expired).IsFalse();
        await Assert.That(decoded).IsEqualTo(claims);

        await Assert.That(codec.TryValidate(token, now.AddMinutes(10), out _, out bool expiredAfter)).IsFalse();
        await Assert.That(expiredAfter).IsTrue();

        int sigIndex = token.LastIndexOf('.') + 1;
        await Assert.That(sigIndex).IsGreaterThan(0);
        await Assert.That(sigIndex).IsLessThan(token.Length);
        char firstSigChar = token[sigIndex] == 'A' ? 'B' : 'A';
        string tampered = $"{token[..sigIndex]}{firstSigChar}{token[(sigIndex + 1)..]}";
        await Assert.That(codec.TryValidate(tampered, now, out _, out bool tamperedExpired)).IsFalse();
        await Assert.That(tamperedExpired).IsFalse();

        JsonElement statePayload = JsonSerializer.SerializeToElement(new { orderId = "ord-42", totalCents = 9900 }, WireOptions);
        var canonical = MakeEnvelope("orders.state", 2, statePayload);
        string compactJson = ServerWorkflowRuntime.SerializeStoredStateEnvelope(canonical);
        await Assert.That(compactJson.Contains("\"digest\"", StringComparison.Ordinal)).IsFalse();
        var restoredCanonical = ServerWorkflowRuntime.DeserializeStoredStateEnvelope(compactJson) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(restoredCanonical.Digest).IsEqualTo(canonical.Digest);
        await Assert.That(restoredCanonical.SchemaId).IsEqualTo("orders.state");
        await Assert.That(restoredCanonical.SchemaVersion).IsEqualTo(2);

        string customDigest = "sha256:" + new string('f', 64);
        var customEnvelope = canonical with { Digest = customDigest };
        string fullJson = ServerWorkflowRuntime.SerializeStoredStateEnvelope(customEnvelope);
        await Assert.That(fullJson.Contains(customDigest, StringComparison.Ordinal)).IsTrue();
        var restoredCustom = ServerWorkflowRuntime.DeserializeStoredStateEnvelope(fullJson) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(restoredCustom.Digest).IsEqualTo(customDigest);
    }

    private static X509Certificate2 CreateSelfSignedCertificate(string subject, TimeSpan notBeforeOffset, TimeSpan notAfterOffset)
    {
        using var rsa = RSA.Create(2048);
        var req = new CertificateRequest(subject, rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        req.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
        req.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment, false));
        var now = DateTimeOffset.UtcNow;
        using var ephemeral = req.CreateSelfSigned(now.Add(notBeforeOffset), now.Add(notAfterOffset));
        byte[] pfx = ephemeral.Export(X509ContentType.Pfx);
        return X509CertificateLoader.LoadPkcs12(pfx, password: null);
    }

    private static CompiledService BuildCompiledService(string workflowName) =>
        ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: workflowName + "-svc",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey(workflowName, 1),
                    "secure.state",
                    "secure-step",
                    [
                        new NodeDefinition(
                            "secure-step",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                            Function: new BindingReference("secure.run", ["secure.state"], "secure.state")),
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

    private static HttpClient CreateRawHttp2Client(Uri baseUri) =>
        new(new SocketsHttpHandler { EnableMultipleHttp2Connections = true }, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };

    private static HttpClient CreateBearerHttp2Client(Uri baseUri, string tenant)
    {
        var client = CreateRawHttp2Client(baseUri);
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", $"tenant:{tenant}");
        return client;
    }

    private static HttpClient CreateSignedHttp2Client(Uri baseUri, byte[] signingKey)
    {
        var inner = new SocketsHttpHandler { EnableMultipleHttp2Connections = true };
        var signer = new BifrostTransportSigningHandler(inner, signingKey);
        return new HttpClient(signer, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
    }

    private static HttpClient CreateTlsHttp2Client(Uri baseUri, X509Certificate2? clientCert)
    {
        var sockets = new SocketsHttpHandler
        {
            EnableMultipleHttp2Connections = true,
        };
        sockets.SslOptions.RemoteCertificateValidationCallback = static (_, _, _, _) => true;
        if (clientCert is not null)
        {
            sockets.SslOptions.ClientCertificates = [clientCert];
        }

        return new HttpClient(sockets, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
    }

    private static async Task<RunningApp> StartSignedSdkWorkerAsync(
        string deploymentName,
        byte[] transportKey,
        Action<BifrostHandlerRegistry> configure)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostHandlerSdk(
            opts =>
            {
                opts.DeploymentName = deploymentName;
                opts.TransportSigningKey = transportKey;
            },
            configure);
        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<RunningApp> StartMtlsSdkWorkerAsync(string deploymentName, X509Certificate2 trustedClientCert)
    {
        using var serverCert = CreateSelfSignedCertificate("CN=localhost", TimeSpan.FromMinutes(-5), TimeSpan.FromHours(2));
        byte[] serverPfx = serverCert.Export(X509ContentType.Pfx);
        var serverCertCopy = X509CertificateLoader.LoadPkcs12(serverPfx, password: null);

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen =>
            {
                listen.Protocols = HttpProtocols.Http2;
                listen.UseHttps(new HttpsConnectionAdapterOptions
                {
                    ServerCertificate = serverCertCopy,
                    ClientCertificateMode = ClientCertificateMode.AllowCertificate,
                    ClientCertificateValidation = static (_, _, _) => true,
                });
            });
        });
        builder.Services.AddBifrostHandlerSdk(
            opts =>
            {
                opts.DeploymentName = deploymentName;
                opts.RequireClientCertificate = true;
                opts.AllowedClientCertificateThumbprints.Add(trustedClientCert.Thumbprint);
            },
            _ => { });
        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()), serverCertCopy);
    }

    private static async Task<RunningApp> StartAuthenticatedServerWithInspectorAsync(
        string connectionString,
        CompiledService compiledService,
        byte[] leaseKey,
        byte[] transportKey)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });

        builder.Services
            .AddAuthentication("TestBearer")
            .AddScheme<AuthenticationSchemeOptions, TestBearerAuthHandler>("TestBearer", _ => { });
        builder.Services.AddAuthorization();

        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.DefaultPoolCapacity = 16;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
            opts.LeaseSigningKey = leaseKey;
            opts.HandlerTransportSigningKey = transportKey;
            opts.RequireAuthenticatedCalls = true;
            opts.AllowTenantHeaderFallback = false;
            opts.TenantClaimType = "bifrost:tenant";
        });

        builder.Services.AddBifrostInspector(compiledService, inspectorOpts =>
        {
            inspectorOpts.AllowProductionHosting = true;
        });

        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostServer();
        app.MapBifrostInspector("/bifrost");
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private sealed class TestBearerAuthHandler(
        IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger,
        UrlEncoder encoder) : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            if (!this.Request.Headers.TryGetValue("Authorization", out var headerValues))
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            string raw = headerValues.ToString();
            if (!raw.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            string token = raw["Bearer ".Length..].Trim();
            if (string.Equals(token, "notenant", StringComparison.Ordinal))
            {
                var noTenantIdentity = new ClaimsIdentity([new Claim(ClaimTypes.Name, "user-no-tenant")], "TestBearer");
                return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(noTenantIdentity), "TestBearer")));
            }

            if (token.StartsWith("tenant:", StringComparison.Ordinal))
            {
                string tenant = token["tenant:".Length..];
                var claims = new[]
                {
                    new Claim(ClaimTypes.Name, $"user-{tenant}"),
                    new Claim("bifrost:tenant", tenant),
                };
                var identity = new ClaimsIdentity(claims, "TestBearer");
                return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(identity), "TestBearer")));
            }

            return Task.FromResult(AuthenticateResult.Fail("Invalid test bearer token."));
        }
    }

    private sealed record RunningApp(WebApplication App, Uri BaseUri, IDisposable? ExtraDisposable = null) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await this.App.StopAsync();
            await this.App.DisposeAsync();
            this.ExtraDisposable?.Dispose();
        }
    }

    private sealed class PrivateDatabase : IAsyncDisposable
    {
        private readonly string adminConnectionString;
        private readonly string dbName;

        private PrivateDatabase(string adminConnectionString, string dbName, string connectionString)
        {
            this.adminConnectionString = adminConnectionString;
            this.dbName = dbName;
            this.ConnectionString = connectionString;
        }

        public string ConnectionString { get; }

        public static async Task<PrivateDatabase> CreateAsync(string baseConnectionString)
        {
            string dbName = $"bifrost_sec_{Guid.NewGuid():N}";
            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConnectionString))
            {
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), conn);
                await cmd.ExecuteNonQueryAsync();
            }

            var builder = new NpgsqlConnectionStringBuilder(baseConnectionString) { Database = dbName };
            return new PrivateDatabase(baseConnectionString, dbName, builder.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            WorkflowConnectionScope.ClearPool(this.ConnectionString);

            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.dbName)} WITH (FORCE)", conn);
            await cmd.ExecuteNonQueryAsync();
        }
    }
}
