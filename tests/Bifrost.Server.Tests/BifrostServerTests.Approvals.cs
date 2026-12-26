// =============================================================================
// <copyright file="BifrostServerTests.Approvals.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net;
using System.Net.Http.Headers;
using System.Security.Claims;
using System.Text.Encodings.Web;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Inspector;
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

namespace Bifrost.Server.Tests;

public sealed partial class BifrostServerTests
{
    [Test]
    public async Task ServerRejectsConflictingDuplicateSignalPayloadsWith409AndAllowsExactIdempotentReplayOverHttp2()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");
                var results = new List<BindingEvaluateResultV1>(batch.Items.Count);
                foreach (var item in batch.Items)
                {
                    if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                    {
                        results.Add(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = 0,
                                NextState = item.CurrentState ?? throw new InvalidOperationException("Expected non-null value."),
                                NextNode = "await-capture",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }
                    else if (item.EvaluateKind == BindingEvaluateKindV1.SignalDelivered)
                    {
                        var finished = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "captured", amount = 250 }, WireOptions));
                        results.Add(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 1,
                                NextState = finished,
                                NextNode = null,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }
                }

                return Results.Json(
                    new BindingEvaluateBatchResponseV1
                    {
                        ProtocolVersion = "1.0",
                        Results = results,
                    },
                    WireOptions);
            });
        });

        string tenant = "tenant-sig-conflict";
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterWorkflowRoute("default", new string('b', 64), "sig-conflict-wf", 1);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);

        using var client = CreateHttp2Client(server.BaseUri, tenant);
        using var startResp = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "sig-conflict-wf",
                WorkflowVersion = 1,
                Scope = "order-sig-1",
                OperationKey = "op-start-sig-1",
                InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "pending", amount = 0 }, WireOptions)),
            }));
        await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        using var firstSignal = await client.PostAsync(
            "/bifrost/v1/workflows:signal",
            JsonContent(new ServerWorkflowSignalRequest
            {
                WorkflowName = "sig-conflict-wf",
                WorkflowVersion = 1,
                Scope = "order-sig-1",
                SignalName = "payment.captured",
                DeduplicationId = "dedup-capture-1",
                Payload = JsonSerializer.SerializeToElement(new { amount = 250 }, WireOptions),
            }));
        await Assert.That(firstSignal.StatusCode).IsEqualTo(HttpStatusCode.OK);

        using var replaySamePayload = await client.PostAsync(
            "/bifrost/v1/workflows:signal",
            JsonContent(new ServerWorkflowSignalRequest
            {
                WorkflowName = "sig-conflict-wf",
                WorkflowVersion = 1,
                Scope = "order-sig-1",
                SignalName = "payment.captured",
                DeduplicationId = "dedup-capture-1",
                Payload = JsonSerializer.SerializeToElement(new { amount = 250 }, WireOptions),
            }));
        await Assert.That(replaySamePayload.StatusCode).IsEqualTo(HttpStatusCode.OK);

        using var conflictPayload = await client.PostAsync(
            "/bifrost/v1/workflows:signal",
            JsonContent(new ServerWorkflowSignalRequest
            {
                WorkflowName = "sig-conflict-wf",
                WorkflowVersion = 1,
                Scope = "order-sig-1",
                SignalName = "payment.captured",
                DeduplicationId = "dedup-capture-1",
                Payload = JsonSerializer.SerializeToElement(new { amount = 999 }, WireOptions),
            }));
        await Assert.That(conflictPayload.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
    }

    [Test]
    public async Task ServerExecutesRbacApprovalDecisionsAndApprovalTimeoutsThroughInspectorEndpointsOverHttp2()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var compiled = CompileServerApprovalCatalog();
        string serviceJson = compiled.PortableJson;
        int decisionEvaluations = 0;

        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");
                var results = new List<BindingEvaluateResultV1>(batch.Items.Count);
                foreach (var item in batch.Items)
                {
                    if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                    {
                        bool shortTimeout = false;
                        if (item.CurrentState is not null)
                        {
                            var payloadElem = JsonSerializer.SerializeToElement(item.CurrentState.Payload, WireOptions);
                            if (payloadElem.ValueKind == JsonValueKind.Object &&
                                payloadElem.TryGetProperty("shortTimeout", out var st) &&
                                st.ValueKind == JsonValueKind.True)
                            {
                                shortTimeout = true;
                            }
                        }

                        results.Add(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = 0,
                                NextState = item.CurrentState!,
                                NextNode = shortTimeout ? "fast-expiring-approval" : "manager-approval",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }
                    else if (item.EvaluateKind == BindingEvaluateKindV1.SignalDelivered)
                    {
                        results.Add(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false, ErrorCode = "InvalidSignal" });
                    }
                    else if (item.EvaluateKind == BindingEvaluateKindV1.ApprovalDecided)
                    {
                        if (Interlocked.Increment(ref decisionEvaluations) == 1)
                        {
                            results.Add(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false, ErrorCode = "TransientFailure" });
                            continue;
                        }

                        string outcome = "Rejected";
                        if (item.Arguments is { Count: > 0 } &&
                            JsonSerializer.SerializeToElement(item.Arguments[0], WireOptions) is { ValueKind: JsonValueKind.Object } argObj &&
                            argObj.TryGetProperty("outcome", out var outProp) &&
                            outProp.GetString() is { } parsed)
                        {
                            outcome = parsed;
                        }

                        var settled = MakeStateEnvelope(JsonSerializer.SerializeToElement(
                            new { stage = "decided", decisionOutcome = outcome },
                            WireOptions));
                        results.Add(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 1,
                                NextState = settled,
                                NextNode = null,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }
                }

                return Results.Json(
                    new BindingEvaluateBatchResponseV1
                    {
                        ProtocolVersion = "1.0",
                        Results = results,
                    },
                    WireOptions);
            });
        });

        string tenant = "tenant-server-approvals";
        await using var server = await StartApprovalInspectorServerHostAsync(db.ConnectionString, workerApp.BaseUri, compiled);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson("dep-approvals-v1", serviceJson);
        await WaitVisitGuard.InstallAsync(db.ConnectionString);

        var started = await runtime.StartWorkflowAsync(
            tenant,
            new ServerWorkflowStartRequest
            {
                WorkflowName = "server-approval-flow",
                WorkflowVersion = 1,
                Scope = "approval-order-1",
                DeploymentId = "dep-approvals-v1",
                OperationKey = "op-approval-1",
                InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { shortTimeout = false }, WireOptions)),
            });
        await Assert.That(started.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(started.CurrentNode).IsEqualTo("manager-approval");

        var paused = await runtime.PauseWorkflowAsync(tenant, "server-approval-flow", 1, "approval-order-1");
        var resumed = await runtime.ResumeWorkflowAsync(tenant, "server-approval-flow", 1, "approval-order-1");
        await Assert.That(resumed.Generation).IsEqualTo(paused.Generation + 1);
        await Assert.That(resumed.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);

        using var ungrantedClient = CreateAuthenticatedApprovalClient(server.BaseUri, tenant, "viewer-1", "orders.viewer");
        using var managerClient = CreateAuthenticatedApprovalClient(server.BaseUri, tenant, "manager-1", "orders.approve");

        using var listResp = await managerClient.GetAsync("/bifrost/api/approvals");
        await Assert.That(listResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var approvals = JsonSerializer.Deserialize<JsonElement>(await listResp.Content.ReadAsStringAsync());
        await Assert.That(approvals.GetArrayLength()).IsEqualTo(1);
        string approvalId = approvals[0].GetProperty("approvalId").GetString()!;

        using var forbiddenResp = await ungrantedClient.PostAsync(
            $"/bifrost/api/approvals/{approvalId}/decide",
            JsonContent(new { decision = "Approved", reason = "unauthorized attempt" }));
        await Assert.That(forbiddenResp.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);

        using var decidedResp = await managerClient.PostAsync(
            $"/bifrost/api/approvals/{approvalId}/decide",
            JsonContent(new { decision = "Approved", reason = "looks good" }));
        await Assert.That(decidedResp.StatusCode).IsEqualTo(HttpStatusCode.OK);

        using var conflictResp = await managerClient.PostAsync(
            $"/bifrost/api/approvals/{approvalId}/decide",
            JsonContent(new { decision = "Rejected", reason = "changed mind" }));
        await Assert.That(conflictResp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        using var attachCts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var attached = await runtime.AttachWorkflowAsync(tenant, "server-approval-flow", 1, "approval-order-1", attachCts.Token);
        await Assert.That(attached).IsNotNull();
        await Assert.That(attached!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        var attachedPayload = JsonSerializer.SerializeToElement(attached.State.Payload, WireOptions);
        await Assert.That(attachedPayload.GetProperty("decisionOutcome").GetString()).IsEqualTo("Approved");
        await Assert.That(Volatile.Read(ref decisionEvaluations)).IsGreaterThanOrEqualTo(2);

        var withSignal = await runtime.SignalWithStartWorkflowAsync(
            tenant,
            new ServerWorkflowSignalWithStartRequest
            {
                WorkflowName = "server-approval-flow",
                Scope = "approval-with-signal",
                DeploymentId = "dep-approvals-v1",
                InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { shortTimeout = false }, WireOptions)),
                SignalName = "early",
                SignalDeduplicationId = "first-delivery",
                SignalPayload = 1,
            });
        await Assert.That(withSignal.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        using var initialWait = await managerClient.GetAsync("/bifrost/api/approvals");
        var pending = JsonSerializer.Deserialize<JsonElement>(await initialWait.Content.ReadAsStringAsync());
        await Assert.That(pending.EnumerateArray().Any(item => item.GetProperty("approvalId").GetString() != approvalId)).IsTrue();

        var timeoutStarted = await runtime.StartWorkflowAsync(
            tenant,
            new ServerWorkflowStartRequest
            {
                WorkflowName = "server-expiring-approval-flow",
                WorkflowVersion = 1,
                Scope = "approval-order-timeout-1",
                DeploymentId = "dep-approvals-v1",
                OperationKey = "op-approval-timeout-1",
                InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { shortTimeout = true }, WireOptions)),
            });
        await Assert.That(timeoutStarted.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);

        var timeoutAttached = await runtime.AttachWorkflowAsync(tenant, "server-expiring-approval-flow", 1, "approval-order-timeout-1", attachCts.Token);
        await Assert.That(timeoutAttached).IsNotNull();
        await Assert.That(timeoutAttached!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        var timeoutPayload = JsonSerializer.SerializeToElement(timeoutAttached.State.Payload, WireOptions);
        await Assert.That(timeoutPayload.GetProperty("decisionOutcome").GetString()).IsEqualTo("TimedOut");
    }

    private static CompiledService CompileServerApprovalCatalog()
    {
        var compilation = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "server-approval-service",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("server-approval-flow", 1),
                    "orders.state",
                    "manager-approval",
                    [
                        new NodeDefinition(
                            "manager-approval",
                            NodeKind.Approval,
                            [
                                new EdgeDefinition(EdgeKind.Approved, "approved", "approved-done"),
                                new EdgeDefinition(EdgeKind.Rejected, "rejected", "rejected-done"),
                            ],
                            ApprovalGrant: "orders.approve",
                            Timeout: TimeSpan.FromMinutes(5)),
                        new NodeDefinition("approved-done", NodeKind.End, []),
                        new NodeDefinition("rejected-done", NodeKind.End, []),
                    ]),
                new WorkflowDefinition(
                    new VersionedKey("server-expiring-approval-flow", 1),
                    "orders.state",
                    "fast-expiring-approval",
                    [
                        new NodeDefinition(
                            "fast-expiring-approval",
                            NodeKind.Approval,
                            [
                                new EdgeDefinition(EdgeKind.Approved, "approved", "approved-done"),
                                new EdgeDefinition(EdgeKind.Rejected, "rejected", "rejected-done"),
                            ],
                            ApprovalGrant: "orders.approve",
                            Timeout: TimeSpan.FromMilliseconds(140)),
                        new NodeDefinition("approved-done", NodeKind.End, []),
                        new NodeDefinition("rejected-done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        });
        if (!compilation.IsSuccess || compilation.Service is null)
        {
            throw new InvalidOperationException("Failed to compile test approval service catalog.");
        }

        return compilation.Service;
    }

    private static HttpClient CreateAuthenticatedApprovalClient(
        Uri baseUri,
        string tenant,
        string actor,
        string grant)
    {
        var client = CreateHttp2Client(baseUri, tenant);
        client.DefaultRequestHeaders.Authorization =
            new AuthenticationHeaderValue("Bearer", $"{tenant}|{actor}|{grant}");
        return client;
    }

    private static async Task<RunningApp> StartApprovalInspectorServerHostAsync(
        string connectionString,
        Uri workerBaseUri,
        CompiledService compiled)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen =>
            {
                listen.Protocols = HttpProtocols.Http2;
            });
        });

        builder.Services
            .AddAuthentication("ApprovalBearer")
            .AddScheme<AuthenticationSchemeOptions, ApprovalGrantAuthHandler>("ApprovalBearer", _ => { });
        builder.Services.AddAuthorization();

        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.TenantClaimType = "bifrost:tenant";
            opts.DefaultHandlerBaseUri = workerBaseUri;
            opts.DefaultPoolCapacity = 32;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });
        builder.Services.AddBifrostDurableInspector(compiled);

        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostServer();
        app.MapBifrostInspector("/bifrost");
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private sealed class ApprovalGrantAuthHandler(
        IOptionsMonitor<AuthenticationSchemeOptions> options,
        ILoggerFactory logger,
        UrlEncoder encoder) : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
    {
        protected override Task<AuthenticateResult> HandleAuthenticateAsync()
        {
            if (!this.Request.Headers.TryGetValue("Authorization", out var values))
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            string raw = values.ToString();
            if (!raw.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
            {
                return Task.FromResult(AuthenticateResult.NoResult());
            }

            string[] parts = raw["Bearer ".Length..].Trim().Split('|');
            if (parts.Length != 3)
            {
                return Task.FromResult(AuthenticateResult.Fail("Malformed test bearer token."));
            }

            var claims = new[]
            {
                new Claim(ClaimTypes.NameIdentifier, parts[1]),
                new Claim(ClaimTypes.Name, parts[1]),
                new Claim("bifrost:tenant", parts[0]),
                new Claim("grant", parts[2]),
            };
            var identity = new ClaimsIdentity(claims, "ApprovalBearer");
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(identity), "ApprovalBearer")));
        }
    }
}
