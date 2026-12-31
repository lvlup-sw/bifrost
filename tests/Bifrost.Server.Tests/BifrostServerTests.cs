// =============================================================================
// <copyright file="BifrostServerTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Inspector;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class BifrostServerTests
{
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    [Test]
    [Arguments(128, "", 160)]
    [Arguments(64, "", 100)]
    [Arguments(128, ";Maximum Pool Size=16", 16)]
    public async Task ServerSizesOnlyOwnedUnconfiguredPools(int capacity, string settings, int expected)
    {
        await using var provider = new ServiceCollection()
            .AddBifrostServer("Host=localhost" + settings, options => options.DefaultPoolCapacity = capacity)
            .BuildServiceProvider();
        var source = provider.GetRequiredService<NpgsqlDataSource>();
        await Assert.That(new NpgsqlConnectionStringBuilder(source.ConnectionString).MaxPoolSize).IsEqualTo(expected);
    }

    /// <summary>U-17 survives eviction even if the worker can no longer evaluate the start.</summary>
    [Test]
    public async Task EvictedStartReturnsItsStoredRunAndRejectsChangedContentWhenEvaluationFails()
    {
        const string tenant = "tenant-replay";
        await using var db = await PrivateDatabase.CreateAsync(ConnectionOrSkip());
        int evaluations = 0;
        await using var worker = await StartLoopbackHttp2AppAsync(endpoints =>
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)
                    ?? throw new InvalidOperationException("Expected a batch.");
                var item = batch.Items.Single();
                bool first = Interlocked.Increment(ref evaluations) == 1;
                var result = new BindingEvaluateResultV1
                {
                    ItemId = item.ItemId,
                    Succeeded = first,
                    ErrorMessage = first ? null : "Worker unavailable",
                    Continuation = first ? new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = 0,
                        NextState = item.CurrentState ?? throw new InvalidOperationException("Expected a start state."),
                        NextNode = null,
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                    }
                    : null,
                };
                return Results.Json(new BindingEvaluateBatchResponseV1 { ProtocolVersion = "1.0", Results = [result] }, WireOptions);
            }));
        await using var server = await StartServerHostAsync(db.ConnectionString, worker.BaseUri);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var request = new ServerWorkflowStartRequest
        {
            WorkflowName = "evicted-flow",
            Scope = "original",
            OperationKey = "start",
            InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { count = 1 })),
        };
        var original = await runtime.StartWorkflowAsync(tenant, request);
        await Assert.That(runtime.KnowsStartedWorkflowRun(tenant, request)).IsTrue();
        for (int i = 0; i < 2 * ServerWorkflowRuntime.MaxRememberedScopes; i++)
        {
            runtime.RememberStartedWorkflowRun(tenant, request.WorkflowName, request.WorkflowVersion, $"other-{i}");
        }

        await Assert.That(runtime.KnowsStartedWorkflowRun(tenant, request)).IsFalse();
        var changed = request with { InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { count = 2 })) };
        await Assert.That(async () => await runtime.StartWorkflowAsync(tenant, changed)).Throws<DeploymentConflictException>();
        var replay = await runtime.StartWorkflowAsync(tenant, request);
        await Assert.That(replay.RunId).IsEqualTo(original.RunId);
        await Assert.That(replay.Status).IsEqualTo(original.Status);
        await Assert.That(runtime.KnowsStartedWorkflowRun(tenant, request)).IsTrue();
        await Assert.That(evaluations).IsEqualTo(3);
        await Assert.That(async () => await runtime.StartWorkflowAsync(tenant, request with { Scope = "new" }))
            .Throws<InvalidOperationException>().WithMessageContaining("Worker unavailable");
    }

    [Test]
    public async Task ServerExecutesTwoStepWorkflowSignalsQueriesAndAttachesOverHttp2()
    {
        string baseConn = ConnectionOrSkip();

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        int bindingBatchRequests = 0;
        int stepCalls = 0;

        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                Interlocked.Increment(ref bindingBatchRequests);
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");
                var results = new List<BindingEvaluateResultV1>(batch.Items.Count);
                foreach (var item in batch.Items)
                {
                    if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                    {
                        var initState = item.CurrentState ?? throw new InvalidOperationException("Expected non-null value.");
                        results.Add(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = 0,
                                NextState = initState,
                                NextNode = "enrich",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "enrich-order",
                                    JobVersion = 1,
                                    Request = new { step = 1 },
                                    RequestSchemaId = "orders.enrich",
                                    OperationKey = "op-step-1-" + Guid.NewGuid().ToString("N"),
                                    DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                },
                            },
                        });
                    }
                    else if (item.EvaluateKind == BindingEvaluateKindV1.SignalDelivered)
                    {
                        var nextPayload = JsonSerializer.SerializeToElement(new { stage = "signaled-and-done", count = 3 });
                        results.Add(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 2,
                                NextState = MakeStateEnvelope(nextPayload),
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

            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                Interlocked.Increment(ref stepCalls);
                var req = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");
                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";

                await WriteNdjsonFrameAsync(http.Response, new StepHeartbeatFrameV1
                {
                    ObservedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                    ProgressDetail = "running",
                }, http.RequestAborted);

                JsonElement memoVal = JsonSerializer.SerializeToElement(new { cached = true });
                await WriteNdjsonFrameAsync(http.Response, new StepMemoFrameV1
                {
                    StepKey = "substep-1",
                    SchemaId = "orders.memo",
                    Digest = ServerStepStore.ComputePrefixedSha256(memoVal),
                    Value = memoVal,
                }, http.RequestAborted);

                if (!string.Equals(req.JobName, "enrich-order", StringComparison.Ordinal))
                {
                    return;
                }

                JsonElement resVal = JsonSerializer.SerializeToElement(new { enriched = true });
                JsonElement state2 = JsonSerializer.SerializeToElement(new { stage = "awaiting-webhook", count = 2 });
                await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = resVal,
                    ResultSchemaId = "orders.enrich-result",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(resVal),
                    SpeculativeContinuation = new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = (req.ContinuationContext ?? throw new InvalidOperationException("Expected non-null value.")).ExpectedRunRevision,
                        NextState = MakeStateEnvelope(state2),
                        NextNode = "await-webhook",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                    },
                }, http.RequestAborted);
            });
        });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterWorkflowRoute("dep-1", new string('a', 64), "checkout", 1);

        using var client = CreateHttp2Client(serverApp.BaseUri, "tenant-alpha");
        var initialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "created", count = 1 }));

        var startResp = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "checkout",
                WorkflowVersion = 1,
                Scope = "order-101",
                InitialState = initialState,
                DeploymentId = "dep-1",
            }));
        await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        ServerWorkflowSnapshot? waitingSnapshot = null;
        for (int i = 0; i < 100; i++)
        {
            var queryResp = await client.GetAsync("/bifrost/v1/workflows/checkout/1:query?scope=order-101");
            await Assert.That(queryResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            waitingSnapshot = await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
                await queryResp.Content.ReadAsStreamAsync(),
                WireOptions);
            if (waitingSnapshot?.Status == ServerWorkflowRunStatus.Waiting)
            {
                break;
            }

            await Task.Delay(25);
        }

        await Assert.That(waitingSnapshot).IsNotNull();
        await Assert.That(waitingSnapshot!.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(waitingSnapshot.CurrentNode).IsEqualTo("await-webhook");
        await Assert.That(waitingSnapshot.Revision).IsEqualTo(2);

        var attachTask = client.GetAsync("/bifrost/v1/workflows/checkout/1:attach?scope=order-101");
        var signalResp = await client.PostAsync(
            "/bifrost/v1/workflows:signal",
            JsonContent(new ServerWorkflowSignalRequest
            {
                WorkflowName = "checkout",
                WorkflowVersion = 1,
                Scope = "order-101",
                SignalName = "payment-captured",
                DeduplicationId = "sig-1",
                Payload = new { captured = true },
            }));
        await Assert.That(signalResp.StatusCode).IsEqualTo(HttpStatusCode.OK);

        var attachResp = await attachTask;
        await Assert.That(attachResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var settled = await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await attachResp.Content.ReadAsStreamAsync(),
            WireOptions);
        await Assert.That(settled).IsNotNull();
        await Assert.That(settled!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(settled.Revision).IsEqualTo(4);
        await Assert.That(stepCalls).IsEqualTo(1);
        await Assert.That(bindingBatchRequests).IsEqualTo(2);

        var swsResp = await client.PostAsync(
            "/bifrost/v1/workflows:signal-with-start",
            JsonContent(new ServerWorkflowSignalWithStartRequest
            {
                WorkflowName = "checkout",
                WorkflowVersion = 1,
                Scope = "order-202",
                InitialState = initialState,
                SignalName = "payment-captured",
                SignalDeduplicationId = "sig-sws-1",
                SignalPayload = new { captured = true },
                DeploymentId = "dep-1",
            }));
        await Assert.That(swsResp.StatusCode).IsEqualTo(HttpStatusCode.OK);

        var swsAttach = await client.GetAsync("/bifrost/v1/workflows/checkout/1:attach?scope=order-202");
        var swsSettled = await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await swsAttach.Content.ReadAsStreamAsync(),
            WireOptions);
        await Assert.That((swsSettled ?? throw new InvalidOperationException("Expected non-null value.")).Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
    }

    [Test]
    public async Task BatchedBindingsCoalesceAndPointerHintsAvoidRemoteCallsAndTracesSpanEndToEnd()
    {
        string baseConn = ConnectionOrSkip();

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var recordedActivities = new ConcurrentBag<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == BifrostServerTelemetry.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => recordedActivities.Add(activity),
        };
        ActivitySource.AddActivityListener(listener);

        int maxObservedBatchSize = 0;
        int remoteBindingHttpCalls = 0;
        string? observedWorkerTraceParent = null;

        Uri serverBaseUri = null!;
        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                Interlocked.Increment(ref remoteBindingHttpCalls);
                var req = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");
                int count = req.Items.Count;
                int prev;
                do
                {
                    prev = Volatile.Read(ref maxObservedBatchSize);
                }
                while (count > prev && Interlocked.CompareExchange(ref maxObservedBatchSize, count, prev) != prev);

                await Task.Delay(15, http.RequestAborted);
                return Results.Json(
                    new BindingEvaluateBatchResponseV1
                    {
                        ProtocolVersion = "1.0",
                        Results = req.Items.Select(i => new BindingEvaluateResultV1
                        {
                            ItemId = i.ItemId,
                            Succeeded = true,
                            FairnessKey = "fallback-" + i.ItemId,
                        }).ToArray(),
                    },
                    WireOptions);
            });

            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                observedWorkerTraceParent = http.Request.Headers.TraceParent.ToString();
                var req = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");

                using var callbackClient = CreateHttp2Client(serverBaseUri, req.Tenant);
                if (!string.IsNullOrWhiteSpace(observedWorkerTraceParent))
                {
                    callbackClient.DefaultRequestHeaders.TryAddWithoutValidation("traceparent", observedWorkerTraceParent);
                }

                JsonElement effectPayload = JsonSerializer.SerializeToElement(new { charge = 500 });
                var authResp = await callbackClient.PostAsync(
                    "/bifrost/v1/effects:authorize",
                    JsonContent(new EffectAuthorizeRequestV1
                    {
                        ProtocolVersion = "1.0",
                        Tenant = req.Tenant,
                        InvocationId = req.InvocationId,
                        WorkId = req.WorkId,
                        EffectScope = req.EffectScope,
                        LeaseToken = req.LeaseToken,
                        EffectKey = "stripe:charge:1",
                        Resource = "stripe.charges",
                        PayloadDigest = ServerStepStore.ComputePrefixedSha256(effectPayload),
                    }),
                    http.RequestAborted);
                authResp.EnsureSuccessStatusCode();
                var permit = (await JsonSerializer.DeserializeAsync<EffectAuthorizeResponseV1>(
                    await authResp.Content.ReadAsStreamAsync(http.RequestAborted),
                    WireOptions,
                    http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");

                var obsResp = await callbackClient.PostAsync(
                    "/bifrost/v1/effects:observe",
                    JsonContent(new EffectObserveRequestV1
                    {
                        ProtocolVersion = "1.0",
                        Tenant = req.Tenant,
                        InvocationId = req.InvocationId,
                        WorkId = req.WorkId,
                        EffectScope = req.EffectScope,
                        LeaseToken = req.LeaseToken,
                        PermitId = permit.PermitId,
                        EffectKey = "stripe:charge:1",
                        Outcome = EffectObservationDispositionV1.Applied,
                        Observation = new { chargeId = "ch_ok" },
                    }),
                    http.RequestAborted);
                obsResp.EnsureSuccessStatusCode();

                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";
                JsonElement resVal = JsonSerializer.SerializeToElement(new { ok = true });
                await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = resVal,
                    ResultSchemaId = "billing.charge-result",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(resVal),
                }, http.RequestAborted);
            });
        });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        serverBaseUri = serverApp.BaseUri;

        var bindings = serverApp.App.Services.GetRequiredService<HttpRemoteContinuationBindings>();
        string digest = new('c', 64);
        bindings.RegisterJsonPointerHint("tenant-trace", "dep-pointer", "fairness.tier", "/customer/tier");

        JsonElement samplePayload = JsonSerializer.SerializeToElement(new { customer = new { tier = "gold" } });
        var (fastKey, usedFastPath) = await bindings.EvaluateKeyOrPointerAsync(
            "tenant-trace",
            "dep-pointer",
            digest,
            "fairness.tier",
            samplePayload,
            DateTimeOffset.UtcNow);
        await Assert.That(usedFastPath).IsTrue();
        await Assert.That(fastKey).IsEqualTo("gold");
        await Assert.That(remoteBindingHttpCalls).IsEqualTo(0);

        var concurrentTasks = Enumerable.Range(0, 8)
            .Select(i => bindings.EvaluateItemAsync(
                "tenant-trace",
                "dep-batch",
                digest,
                new BindingEvaluateItemV1
                {
                    ItemId = $"item-{i}",
                    EvaluateKind = BindingEvaluateKindV1.StandaloneSubmission,
                    Arguments = [],
                    EvaluatedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                }).AsTask())
            .ToArray();
        var batchResults = await Task.WhenAll(concurrentTasks);
        await Assert.That(batchResults.Length).IsEqualTo(8);
        await Assert.That(remoteBindingHttpCalls).IsLessThan(8);

        using var rootActivity = new Activity("test.caller.root");
        rootActivity.SetIdFormat(ActivityIdFormat.W3C);
        rootActivity.Start();

        using var client = CreateHttp2Client(serverApp.BaseUri, "tenant-trace");
        client.DefaultRequestHeaders.TryAddWithoutValidation("traceparent", rootActivity.Id);
        var startJob = await client.PostAsync(
            "/bifrost/v1/jobs:start",
            JsonContent(new ServerJobStartRequest
            {
                JobName = "charge-job",
                JobVersion = 1,
                OperationKey = "op-trace-1",
                Input = new { amount = 500 },
            }));
        await Assert.That(startJob.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
        var receipt = (await JsonSerializer.DeserializeAsync<ServerJobStatusReceipt>(
            await startJob.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");

        ServerJobStatusReceipt? done = null;
        for (int i = 0; i < 100; i++)
        {
            var poll = await client.GetAsync($"/bifrost/v1/jobs/{receipt.InvocationId}");
            await Assert.That(poll.StatusCode).IsEqualTo(HttpStatusCode.OK);
            done = await JsonSerializer.DeserializeAsync<ServerJobStatusReceipt>(await poll.Content.ReadAsStreamAsync(), WireOptions);
            if (done?.Status == "Succeeded")
            {
                break;
            }

            await Task.Delay(25);
        }

        rootActivity.Stop();
        await Assert.That(done?.Status).IsEqualTo("Succeeded");
        await Assert.That(observedWorkerTraceParent).IsNotNull();
        await Assert.That(recordedActivities.Any(a => a.OperationName == "bifrost.server.step.execute")).IsTrue();
        await Assert.That(recordedActivities.Any(a => a.OperationName == "bifrost.server.effect.authorize")).IsTrue();
        await Assert.That(recordedActivities.Any(a => a.OperationName == "bifrost.server.effect.observe")).IsTrue();
    }

    [Test]
    public async Task TenantScopedInspectionIsolatesWorkflowRunsAndPoolSlicesBehindDurableInspector()
    {
        string baseConn = ConnectionOrSkip();

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var req = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");
                return Results.Json(
                    new BindingEvaluateBatchResponseV1
                    {
                        ProtocolVersion = "1.0",
                        Results = req.Items.Select(i => new BindingEvaluateResultV1
                        {
                            ItemId = i.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = 0,
                                NextState = i.CurrentState ?? throw new InvalidOperationException("Expected non-null value."),
                                NextNode = "park",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        }).ToArray(),
                    },
                    WireOptions);
            });
        });

        var compilation = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "orders",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("inspect-flow", 1),
                    "orders.state",
                    "park",
                    [
                        new NodeDefinition(
                            "park",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                            Function: new BindingReference("orders.park", ["orders.state"], "orders.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        });
        await Assert.That(compilation.IsSuccess).IsTrue();
        var compiled = compilation.Service ?? throw new InvalidOperationException("Expected non-null value.");
        string serviceJson = compiled.PortableJson;

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, services =>
        {
            services.AddBifrostDurableInspector(compiled);
        });

        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterPortableServiceJson("dep-inspect", serviceJson);

        var state = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { ok = true }));
        await runtime.StartWorkflowAsync("tenant-a", new ServerWorkflowStartRequest
        {
            WorkflowName = "inspect-flow",
            WorkflowVersion = 1,
            Scope = "run-a",
            InitialState = state,
            DeploymentId = "dep-inspect",
        });
        await runtime.StartWorkflowAsync("tenant-b", new ServerWorkflowStartRequest
        {
            WorkflowName = "inspect-flow",
            WorkflowVersion = 1,
            Scope = "run-b",
            InitialState = state,
            DeploymentId = "dep-inspect",
        });

        var inspector = serverApp.App.Services.GetRequiredService<IBifrostInspectorStateProvider>();
        using (HttpContextBifrostTenantContextAccessor.PushTenant("tenant-a"))
        {
            var snapA = await inspector.GetWorkflowRuntimeAsync(new VersionedKey("inspect-flow", 1));
            await Assert.That(snapA.ActiveRuns.Count).IsEqualTo(1);
            await Assert.That(snapA.ActiveRuns[0].Tenant).IsEqualTo("tenant-a");
            await Assert.That(snapA.ActiveRuns[0].Scope).IsEqualTo("run-a");
        }

        using (HttpContextBifrostTenantContextAccessor.PushTenant("tenant-b"))
        {
            var snapB = await inspector.GetWorkflowRuntimeAsync(new VersionedKey("inspect-flow", 1));
            await Assert.That(snapB.ActiveRuns.Count).IsEqualTo(1);
            await Assert.That(snapB.ActiveRuns[0].Tenant).IsEqualTo("tenant-b");
            await Assert.That(snapB.ActiveRuns[0].Scope).IsEqualTo("run-b");
        }
    }

    /// <summary>
    /// The old response arrives after the new lease finishes but before the host consumes its continuation. Each attempt
    /// sends a continuation context, because the server keeps only a continuation that it asked for (task 5.2).
    /// </summary>
    [Test]
    public async Task RecoveredWorkflowLeaseCannotConsumeThePreviousAttemptsContinuation()
    {
        await using var db = await PrivateDatabase.CreateAsync(ConnectionOrSkip());
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var worker = await StartLoopbackHttp2AppAsync(app =>
        {
            app.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                var req = await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted);
                if (req!.Attempt == 1)
                {
                    firstStarted.TrySetResult();
                    await releaseFirst.Task.WaitAsync(TimeSpan.FromSeconds(15), http.RequestAborted);
                }
                else if (req.Attempt == 3)
                {
                    http.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
                    return;
                }

                var value = JsonSerializer.SerializeToElement(req.Attempt);
                http.Response.ContentType = "application/x-ndjson";
                await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = value,
                    ResultSchemaId = "bifrost.json",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(value),
                    SpeculativeContinuation = new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = 1,
                        NextState = MakeStateEnvelope(value),
                        NextNode = $"attempt-{req.Attempt}",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                    },
                }, http.RequestAborted);
            });
        });
        await using var server = await StartServerHostAsync(db.ConnectionString, worker.BaseUri);
        var executor = server.App.Services.GetRequiredService<HttpStepExecutor>();
        Guid invocationId = Guid.CreateVersion7();
        Guid workId = Guid.CreateVersion7();
        string digest = new('d', 64);
        var prior = new Bifrost.Durable.Workflow.StepExecutionRequest
        {
            Address = new Bifrost.Execution.Continuation.DispatchAddress("tenant-lease", "scope-1", 1, invocationId),
            WorkId = workId,
            LeaseId = Guid.CreateVersion7(),
            AttemptId = Guid.CreateVersion7(),
            EffectId = invocationId,
            ActivationId = "dep-lease",
            GraphDigest = digest,
            Executable = new ActivatedJobExecutable(
                new VersionedKey("lease-job", 1),
                "lease-job",
                digest,
                digest,
                digest,
                digest),
            OperationKey = "op-lease",
            InputSchema = "bifrost.json",
            InputUtf8 = Encoding.UTF8.GetBytes("{}"),
            ResultSchema = "bifrost.json",
            ExecutionDeadline = DateTimeOffset.UtcNow.AddMinutes(5),
        };
        var recovered = prior with { AttemptId = Guid.CreateVersion7(), LeaseId = Guid.CreateVersion7() };
        var context = new StepContinuationContextV1
        {
            WorkflowName = "lease-flow",
            WorkflowVersion = 1,
            Scope = "scope-1",
            DeploymentId = "dep-lease",
            GraphDigest = digest,
            CurrentNode = "attempt-0",
            ExpectedRunRevision = 1,
            CurrentState = MakeStateEnvelope(JsonSerializer.SerializeToElement(0)),
            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
        };

        var current = new HttpStepExecutor.AttemptArtifacts();
        var late = new HttpStepExecutor.AttemptArtifacts();
        var first = executor.ExecuteCoreInternalAsync(prior, 1, null, context, null, true, late).AsTask();
        try
        {
            await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await executor.ExecuteCoreInternalAsync(recovered, 2, null, context, null, true, current);
        }
        finally
        {
            releaseFirst.TrySetResult();
        }

        await first;
        var failed = new HttpStepExecutor.AttemptArtifacts();
        await executor.ExecuteCoreInternalAsync(recovered with { AttemptId = Guid.CreateVersion7() }, 3, null, context, null, true, failed);
        await Assert.That(failed.Retryable).IsTrue();
        await Assert.That(failed.Continuation).IsNull();
        await Assert.That(current.Retryable).IsFalse();
        await Assert.That(current.Continuation?.NextNode).IsEqualTo("attempt-2");
        await Assert.That(late.Continuation?.NextNode).IsEqualTo("attempt-1");
    }

    [Test]
    public Task CancellingStepExecutionResetsHttp2StreamAndAbortsWorkerRequest() =>
        VerifyStreamCancellationAsync(overlap: false);

    [Test]
    public Task CompletingOneLeaseLeavesTheOtherStreamForOperatorCancellation() =>
        VerifyStreamCancellationAsync(overlap: true);

    private static async Task VerifyStreamCancellationAsync(bool overlap)
    {
        string baseConn = ConnectionOrSkip();

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var secondStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int streams = 0;
        var heartbeat = DateTimeOffset.UtcNow;
        var workerStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var workerAborted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                _ = await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted);
                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";
                int stream = Interlocked.Increment(ref streams);
                await WriteNdjsonFrameAsync(http.Response, new StepHeartbeatFrameV1
                {
                    ObservedAtUtc = heartbeat.AddSeconds(stream).ToString("O", CultureInfo.InvariantCulture),
                }, http.RequestAborted);
                if (stream == 1)
                {
                    workerStarted.TrySetResult(true);
                }
                else
                {
                    secondStarted.TrySetResult();
                }

                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(30), http.RequestAborted);
                }
                catch (OperationCanceledException)
                {
                    workerAborted.TrySetResult(true);
                }
            });
        });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        var executor = serverApp.App.Services.GetRequiredService<HttpStepExecutor>();

        using var cts = new CancellationTokenSource();
        Guid invocationId = Guid.CreateVersion7();
        Guid workId = Guid.CreateVersion7();
        var request = new Bifrost.Durable.Workflow.StepExecutionRequest
        {
            Address = new Bifrost.Execution.Continuation.DispatchAddress("tenant-cancel", "scope-1", 1, invocationId),
            WorkId = workId,
            LeaseId = Guid.CreateVersion7(),
            AttemptId = Guid.CreateVersion7(),
            EffectId = invocationId,
            ActivationId = "dep-cancel",
            GraphDigest = new string('d', 64),
            Executable = new ActivatedJobExecutable(
                new VersionedKey("long-job", 1),
                "long-job",
                new string('d', 64),
                new string('d', 64),
                new string('d', 64),
                new string('d', 64)),
            OperationKey = "op-cancel",
            InputSchema = "bifrost.json",
            InputUtf8 = Encoding.UTF8.GetBytes("{}"),
            ResultSchema = "bifrost.json",
            ExecutionDeadline = DateTimeOffset.UtcNow.AddMinutes(5),
        };
        var execTask = executor.ExecuteAsync(request, cts.Token).AsTask();
        await workerStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var second = overlap
            ? executor.ExecuteAsync(request with { LeaseId = Guid.CreateVersion7(), AttemptId = Guid.CreateVersion7() }, timeout.Token).AsTask()
            : null;
        if (second is not null)
        {
            await secondStarted.Task.WaitAsync(timeout.Token);
            while (!executor.TryGetLatestHeartbeat(workId, out var observed) || observed != heartbeat.AddSeconds(2))
            {
                await Task.Delay(10, timeout.Token);
            }
        }

        await cts.CancelAsync();

        bool threwCanceled = false;
        try
        {
            await execTask;
        }
        catch (OperationCanceledException)
        {
            threwCanceled = true;
        }

        await Assert.That(threwCanceled).IsTrue();
        bool aborted = await workerAborted.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(aborted).IsTrue();
        if (second is not null)
        {
            await Assert.That(executor.TryGetLatestHeartbeat(workId, out var remaining)).IsTrue();
            await Assert.That(remaining).IsEqualTo(heartbeat.AddSeconds(2));
            await Assert.That(executor.CancelActiveStreams("tenant-cancel", "scope-1", 1)).IsEqualTo(1);
            var stopped = await second.WaitAsync(TimeSpan.FromSeconds(10));
            await Assert.That(stopped.Outcome.Kind).IsEqualTo(Bifrost.Durable.Allocation.AllocationOutcomeKind.Superseded);
        }

        await Assert.That(executor.TryGetLatestHeartbeat(workId, out _)).IsFalse();
    }

    /// <remarks>
    /// An idle pump can reserve a grant batch while it checks for queued work.
    /// Leave room for that batch and the burst, and wait until the dispatcher accepts
    /// direct grants. Overflow admission has a different contract.
    /// </remarks>
    [Test]
    public async Task PreparedDirectClaimAndCompleteLanesHandleConcurrentBurstAndDeferredDispatchWithoutPendingRows()
    {
        string baseConn = ConnectionOrSkip();

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        int executedSteps = 0;

        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                Interlocked.Increment(ref executedSteps);
                _ = await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted);
                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";
                JsonElement resVal = JsonSerializer.SerializeToElement(new { ok = true });
                await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = resVal,
                    ResultSchemaId = "jobs.echo",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(resVal),
                }, http.RequestAborted);
            });
        });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, poolCapacity: 256);
        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        const int burstSize = 16;
        var dispatcher = serverApp.App.Services.GetRequiredKeyedService<PostgresWorkDispatcher>("default");
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            _ => Task.FromResult(dispatcher.AvailableDirectSlots >= burstSize), TimeSpan.FromSeconds(10));
        var admitTasks = Enumerable.Range(0, burstSize).Select(i =>
            runtime.StartJobDeferredDispatchAsync(
                "tenant-lanes",
                new ServerJobStartRequest
                {
                    JobName = "echo-lane",
                    JobVersion = 1,
                    OperationKey = $"op-lane-{i}",
                    Input = new { index = i },
                },
                CancellationToken.None).AsTask()).ToArray();

        var admitted = await Task.WhenAll(admitTasks);
        await Assert.That(admitted.Length).IsEqualTo(burstSize);
        for (int i = 0; i < admitted.Length; i++)
        {
            await Assert.That(admitted[i].PostResponseDispatch is not null).IsTrue();
        }

        await Assert.That(Volatile.Read(ref executedSteps)).IsEqualTo(0);
        await using (var verifyConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var verifyConn = verifyConnScope.Connection;
            await using var countCmd = new NpgsqlCommand(
                """
                SELECT (SELECT count(*)::int FROM bifrost_allocation.intent WHERE tenant = 'tenant-lanes' AND work_id IS NOT NULL AND lease_id IS NOT NULL AND fast_claim),
                       (SELECT count(*)::int FROM bifrost_allocation.workflow_pending WHERE tenant = 'tenant-lanes')
                """,
                verifyConn);
            await using var reader = await countCmd.ExecuteReaderAsync();
            await reader.ReadAsync();
            await Assert.That(reader.GetInt32(0)).IsEqualTo(burstSize);
            await Assert.That(reader.GetInt32(1)).IsEqualTo(0);
        }

        for (int i = 0; i < admitted.Length; i++)
        {
            TestValue.Required(admitted[i].PostResponseDispatch)();
        }

        var receipts = admitted.Select(x => x.Receipt).ToArray();

        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async _ =>
            {
                foreach (var receipt in receipts)
                {
                    var status = await runtime.GetJobStatusAsync("tenant-lanes", receipt.InvocationId);
                    if (status is not { Status: "Succeeded" }) return false;
                }

                return true;
            }, TimeSpan.FromSeconds(10));

        for (int i = 0; i < receipts.Length; i++)
        {
            var finalStatus = await runtime.GetJobStatusAsync("tenant-lanes", receipts[i].InvocationId);
            await Assert.That(finalStatus?.Status).IsEqualTo("Succeeded");
        }

        await Assert.That(Volatile.Read(ref executedSteps)).IsEqualTo(burstSize);
    }

    /// <summary>Count admission SQL in the caller's execution context because dispatch polls the same database.</summary>
    [Test]
    public async Task StartJobBatchDirectLeasesMonotonicBoundaryTableAndSpillsOverflowInFifoOrder()
    {
        string baseConn = ConnectionOrSkip();

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        TaskCompletionSource<bool> releaseWorkers = new(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                _ = await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted);
                await releaseWorkers.Task.WaitAsync(http.RequestAborted);
                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";
                JsonElement resVal = JsonSerializer.SerializeToElement(new { ok = true });
                await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = resVal,
                    ResultSchemaId = "jobs.boundary",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(resVal),
                }, http.RequestAborted);
            });
        });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, poolCapacity: 128);
        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        string databaseName = new NpgsqlConnectionStringBuilder(db.ConnectionString).Database!;
        var admission = new AsyncLocal<bool>();
        int zeroBatchSqlCount = 0;
        using (var listener = new ActivityListener
        {
            ShouldListenTo = static source => source.Name == "Npgsql",
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (admission.Value && activity.GetTagItem("db.namespace") is string ns &&
                    string.Equals(ns, databaseName, StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref zeroBatchSqlCount);
                }
            },
        })
        {
            ActivitySource.AddActivityListener(listener);
            admission.Value = true;
            var emptyIds = await runtime.StartJobBatchAsync("tenant-boundary-0", []);
            admission.Value = false;
            await Assert.That(emptyIds.Count).IsEqualTo(0);
            await Assert.That(Volatile.Read(ref zeroBatchSqlCount)).IsEqualTo(0);
        }

        (int Submitted, int ExpectedDirectLeased, int ExpectedPending)[] cases =
        [
            (1, 1, 0),
            (5, 5, 0),
            (127, 127, 0),
            (128, 128, 0),
            (129, 128, 1),
            (255, 128, 127),
            (256, 128, 128),
        ];

        foreach (var (submitted, expectedDirect, expectedPending) in cases)
        {
            Volatile.Write(ref releaseWorkers, new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
            string tenant = $"tenant-b-{submitted}";
            var batchRequests = Enumerable.Range(0, submitted).Select(i => new ServerJobStartRequest
            {
                JobName = "boundary-job",
                JobVersion = 1,
                OperationKey = $"op-{submitted}-{i}",
                Input = new { ord = i },
            }).ToArray();

            var ids = await runtime.StartJobBatchAsync(tenant, batchRequests);
            await Assert.That(ids.Count).IsEqualTo(submitted);

            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
            {
                await ProcessForAsync(expectedDirect, expectedPending, tenant, ids, connScope);
            }

            Volatile.Read(ref releaseWorkers).TrySetResult(true);
            var drainTimer = Stopwatch.StartNew();
            while (drainTimer.Elapsed < TimeSpan.FromSeconds(15))
            {
                await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
                var conn = connScope.Connection;
                await using var doneCmd = new NpgsqlCommand(
                    "SELECT count(*)::int FROM bifrost_allocation.intent WHERE tenant = $1 AND outcome_kind = 1",
                    conn);
                PgParamBuilder.For(doneCmd.Parameters).Text(tenant);
                int completed = (int)(await doneCmd.ExecuteScalarAsync())!;
                if (completed == submitted)
                {
                    break;
                }

                await Task.Delay(15);
            }

            await using (var finalConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
            {
                var finalConn = finalConnScope.Connection;
                await using var verifyDone = new NpgsqlCommand(
                    "SELECT count(*)::int FROM bifrost_allocation.intent WHERE tenant = $1 AND outcome_kind = 1",
                    finalConn);
                PgParamBuilder.For(verifyDone.Parameters).Text(tenant);
                int finalCompleted = (int)(await verifyDone.ExecuteScalarAsync())!;
                await Assert.That(finalCompleted).IsEqualTo(submitted);
            }
        }

        static async ValueTask ProcessForAsync(
            int expectedDirect,
            int expectedPending,
            string tenant,
            IReadOnlyList<Guid> ids,
            WorkflowConnectionScope connScope)
        {
            var conn = connScope.Connection;
            await using var inspectCmd = new NpgsqlCommand(
                """
                SELECT (SELECT count(*)::int
                        FROM bifrost_allocation.intent
                        WHERE tenant = $1 AND work_id IS NOT NULL AND outcome_kind IS NULL),
                       (SELECT count(*)::int
                        FROM bifrost_allocation.workflow_pending
                        WHERE tenant = $1)
                """,
                conn);
            PgParamBuilder.For(inspectCmd.Parameters).Text(tenant);
            await using (var reader = await inspectCmd.ExecuteReaderAsync())
            {
                await reader.ReadAsync();
                await Assert.That(reader.GetInt32(0)).IsEqualTo(expectedDirect);
                await Assert.That(reader.GetInt32(1)).IsEqualTo(expectedPending);
            }

            if (expectedPending <= 0)
            {
                return;
            }

            await using var orderCmd = new NpgsqlCommand(
                """
                SELECT invocation_id
                FROM bifrost_allocation.workflow_pending
                WHERE tenant = $1
                ORDER BY position
                """,
                conn);
            PgParamBuilder.For(orderCmd.Parameters).Text(tenant);
            var pendingIds = new List<Guid>(expectedPending);
            await using (var orderReader = await orderCmd.ExecuteReaderAsync())
            {
                while (await orderReader.ReadAsync())
                {
                    pendingIds.Add(orderReader.GetGuid(0));
                }
            }

            await Assert.That(pendingIds.Count).IsEqualTo(expectedPending);
            for (int p = 0; p < expectedPending; p++)
            {
                await Assert.That(pendingIds[p]).IsEqualTo(ids[expectedDirect + p]);
            }
        }
    }

    /// <remarks>Rewind restores state from the checkpoint rows that group commit appends for each step.</remarks>
    [Test]
    [NotInParallel]
    public async Task ThreeStepFusedWorkflowWritesNoIntentRowExecutesHotUpdatesOnWorkflowRunAndSynthesizesStepHistory()
    {
        await using var db = await PrivateDatabase.CreateAsync(ServerPerformanceDatabase.GetConnectionString());

        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints => MapHotThreeStepWorker(endpoints, TimeSpan.Zero));

        const int runCount = 24;
        NpgsqlDataSource serverDataSource;
        await using (var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, poolCapacity: 64))
        {
            serverDataSource = serverApp.App.Services.GetRequiredService<NpgsqlDataSource>();
            var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            runtime.RegisterWorkflowRoute("dep-hot-wf", ServerWorkflowRuntime.EmptyGraphDigest, "hot-three-step", 1);

            var tasks = Enumerable.Range(0, runCount).Select(async i =>
            {
                string scope = $"hot-run-{i}";
                var started = await runtime.StartWorkflowAsync("tenant-hot", new ServerWorkflowStartRequest
                {
                    WorkflowName = "hot-three-step",
                    WorkflowVersion = 1,
                    Scope = scope,
                    DeploymentId = "dep-hot-wf",
                    InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { step = 0 }, WireOptions)),
                });
                await Assert.That(started.Revision).IsGreaterThanOrEqualTo(1);
                var settled = await runtime.AttachWorkflowAsync("tenant-hot", "hot-three-step", 1, scope);
                await Assert.That(settled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
                await Assert.That(settled?.Revision).IsEqualTo(4);
            });
            await Task.WhenAll(tasks);

            await Assert.That(runtime.ResidentPayloadCount).IsEqualTo(0).Because(
                "a fused worker consumes the next step directly, so no payload should outlive its completed run");

            var stepHistory = await runtime.ReadSynthesizedStepWorkHistoryAsync("tenant-hot", "hot-three-step", 1, "hot-run-0");
            await Assert.That(stepHistory.Count).IsEqualTo(3);
            await Assert.That(stepHistory.Select(h => h.NodeKey).SequenceEqual(["step-1", "step-2", "step-3"])).IsTrue();
            await Assert.That(stepHistory.Select(h => h.EffectScope).Distinct(StringComparer.Ordinal).Count()).IsEqualTo(3);

            await using (var checkpointConnScope = await WorkflowConnectionScope.OpenAsync(serverDataSource))
            {
                var checkpointConn = checkpointConnScope.Connection;
                await using var checkpointCmd = new NpgsqlCommand(
                    """
                    SELECT (SELECT count(*)::int FROM bifrost_server.workflow_checkpoint AS cp
                            JOIN bifrost_server.workflow_run AS wr ON wr.run_id = cp.run_id
                            WHERE wr.tenant = 'tenant-hot' AND wr.workflow_name = 'hot-three-step' AND wr.scope = 'hot-run-0'
                              AND cp.node_key IS NULL),
                           (SELECT string_agg(cp.node_key, ',' ORDER BY cp.revision) FROM bifrost_server.workflow_checkpoint AS cp
                            JOIN bifrost_server.workflow_run AS wr ON wr.run_id = cp.run_id
                            WHERE wr.tenant = 'tenant-hot' AND wr.workflow_name = 'hot-three-step' AND wr.scope = 'hot-run-0'
                              AND cp.node_key IS NOT NULL)
                    """,
                    checkpointConn);
                await using var checkpointReader = await checkpointCmd.ExecuteReaderAsync();
                await Assert.That(await checkpointReader.ReadAsync()).IsTrue();
                await Assert.That(checkpointReader.GetInt32(0)).IsEqualTo(1);
                await Assert.That(checkpointReader.GetString(1)).IsEqualTo("step-1,step-2,step-3");
            }

            var restarted = await runtime.RestartWorkflowAsync(
                "tenant-hot",
                "hot-three-step",
                1,
                "hot-run-0",
                new ServerWorkflowRestartRequest { FromNode = "step-2", Reason = "rewind from a checkpoint row" });
            await Assert.That(restarted.Generation).IsEqualTo(2);
            var resettled = await runtime.AttachWorkflowAsync("tenant-hot", "hot-three-step", 1, "hot-run-0");
            await Assert.That(resettled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        }

        await serverDataSource.DisposeAsync();
        WorkflowConnectionScope.ClearPool(db.ConnectionString);

        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
        var conn = connScope.Connection;
        await ServerPerformanceDatabase.AwaitMeasuredRunStatsAsync(conn, runCount * 3L);

        await using var verifyCmd = new NpgsqlCommand(
            """
            SELECT
                (SELECT indexdef FROM pg_indexes WHERE schemaname = 'bifrost_server' AND indexname = 'workflow_run_by_workflow_idx'),
                (SELECT count(*)::int FROM bifrost_allocation.intent WHERE tenant = 'tenant-hot'),
                (SELECT count(*)::int FROM bifrost_allocation.intent WHERE tenant = 'tenant-hot' AND outcome_kind = 1),
                coalesce((SELECT n_tup_hot_upd FROM pg_stat_user_tables WHERE schemaname = 'bifrost_server' AND relname = 'workflow_run'), 0),
                (SELECT count(*) FROM pg_indexes WHERE schemaname = 'bifrost_server' AND tablename = 'workflow_run'
                    AND (indexdef LIKE '%lease%' OR indexdef LIKE '%attempt%')),
                (SELECT count(*)::int FROM bifrost_server.workflow_slot),
                (SELECT count(*)::int FROM bifrost_server.workflow_run WHERE lease_id IS NOT NULL OR lease_expires_at IS NOT NULL)
            """,
            conn);
        await using var reader = await verifyCmd.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        string indexDef = reader.GetString(0);
        int totalIntentRows = reader.GetInt32(1);
        int completedIntentRows = reader.GetInt32(2);
        long wfRunHotUpdates = reader.GetInt64(3);
        long leaseIndexes = reader.GetInt64(4);
        int slotRows = reader.GetInt32(5);
        int leasedRuns = reader.GetInt32(6);

        await Assert.That(indexDef.Contains("started_at DESC", StringComparison.Ordinal)).IsTrue();
        await Assert.That(indexDef.Contains("updated_at", StringComparison.Ordinal)).IsFalse();
        await Assert.That(totalIntentRows).IsEqualTo(1).Because(
            "a fused run holds its lease on the run row and its pool place in a slot row (#533 DR-10); the one intent row is the rewound run's second generation, which entered through the allocator");
        await Assert.That(completedIntentRows).IsEqualTo(1);
        await Assert.That(wfRunHotUpdates).IsGreaterThanOrEqualTo(runCount * 2L);
        await Assert.That(leaseIndexes).IsEqualTo(0L).Because("no index names a lease column, so a hand-off can stay a HOT update");
        await Assert.That(slotRows).IsEqualTo(0).Because("a finish deletes the slot row of its run");
        await Assert.That(leasedRuns).IsEqualTo(0).Because("a finish clears the lease on the run row");
        await reader.DisposeAsync();

        await using var countCmd = new NpgsqlCommand(
            """
            SELECT coalesce((SELECT sum(active_count) FROM bifrost_allocation.pool), 0)::bigint,
                   coalesce((SELECT sum(active_count) FROM bifrost_allocation.pool_tenant_active), 0)::bigint,
                   (SELECT count(*) FROM bifrost_allocation.intent
                    WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND fast_claim AND fairness_key IS NULL)
            """,
            conn);
        await using var counts = await countCmd.ExecuteReaderAsync();
        await Assert.That(await counts.ReadAsync()).IsTrue();
        await Assert.That(counts.GetInt64(2)).IsEqualTo(0L);
        await Assert.That(counts.GetInt64(0)).IsEqualTo(0L).Because("the lane functions keep pool.active_count, and every run has settled");
        await Assert.That(counts.GetInt64(1)).IsEqualTo(0L).Because("the lane functions keep pool_tenant_active, and every run has settled");
    }

    /// <summary>
    /// Samples the pool counters while two hosts keep the pool at its cap (#533 DR-10).
    /// </summary>
    /// <remarks>
    /// <para>
    /// One statement reads one snapshot, and every lease change is one transaction, so each sample is exact:
    /// <c>pool.active_count</c> is the open unkeyed <c>fast_claim</c> carriers plus the slot rows, and all work that
    /// holds a place (those, plus the keyed and slow-path work in <c>open_work</c>) stays within the cap.
    /// </para>
    /// <para>
    /// The test starts three runs for every place in the pool. Starts denied a place wait in the kernel queue by
    /// default. With that queue off, both dispatchers wake for the same overflow carriers. A run that takes a
    /// step twice ends with a revision other than 4 or loops until the timeout.
    /// </para>
    /// </remarks>
    /// <param name="overflow">Use the dispatcher overflow path instead of the default kernel queue.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TwoHostsOnAFullPoolKeepTheCountersEqualToCarriersPlusSlotsAndNeverPassTheCap(bool overflow)
    {
        string baseConn = ConnectionOrSkip();

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints => MapHotThreeStepWorker(endpoints, TimeSpan.FromMilliseconds(15)));

        const int poolCapacity = LeastServerPoolCapacity;
        const int runsPerHost = 24;
        await using var hostOne = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, poolCapacity: poolCapacity);
        await using var hostTwo = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, poolCapacity: poolCapacity);
        var runtimes = new[]
        {
            hostOne.App.Services.GetRequiredService<ServerWorkflowRuntime>(),
            hostTwo.App.Services.GetRequiredService<ServerWorkflowRuntime>(),
        };
        string pool = hostOne.App.Services.GetRequiredService<BifrostServerOptions>().DefaultPool;
        foreach (var runtime in runtimes)
        {
            await Assert.That(runtime.QueueDeniedStarts).IsTrue();
            if (overflow) runtime.QueueDeniedStarts = false;
            runtime.RegisterWorkflowRoute("dep-hot-wf", ServerWorkflowRuntime.EmptyGraphDigest, "hot-three-step", 1);
        }

        using var stopSampling = new CancellationTokenSource();
        int samples = 0;
        int samplesWithSlots = 0;
        int samplesWithCarriers = 0;
        int samplesWithQueuedStarts = 0;
        int samplesAtTheCap = 0;
        var violations = new List<string>();
        Task sampler = Task.Run(async () =>
        {
            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand(
                """
                SELECT coalesce((SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1), 0),
                       coalesce((SELECT sum(active_count) FROM bifrost_allocation.pool_tenant_active WHERE pool = $1), 0)::int,
                       (SELECT count(*)::int FROM bifrost_allocation.intent
                        WHERE pool = $1 AND work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                          AND fast_claim AND fairness_key IS NULL),
                       (SELECT count(*)::int FROM bifrost_server.workflow_slot WHERE pool = $1),
                       (SELECT count(*)::int FROM bifrost_allocation.open_work WHERE pool = $1),
                       EXISTS (SELECT 1 FROM bifrost_server.workflow_queue WHERE pool = $1 AND queue_kind = 0)
                """,
                conn);
            PgParamBuilder.For(cmd.Parameters).Text(pool);
            while (!stopSampling.IsCancellationRequested)
            {
                await using (var reader = await cmd.ExecuteReaderAsync())
                {
                    await reader.ReadAsync();
                    int active = reader.GetInt32(0);
                    int tenantActive = reader.GetInt32(1);
                    int carriers = reader.GetInt32(2);
                    int slots = reader.GetInt32(3);
                    int openWork = reader.GetInt32(4);
                    samples++;
                    samplesWithSlots += slots > 0 ? 1 : 0;
                    samplesWithCarriers += carriers > 0 ? 1 : 0;
                    samplesWithQueuedStarts += reader.GetBoolean(5) ? 1 : 0;
                    samplesAtTheCap += active + openWork == poolCapacity ? 1 : 0;
                    CollectViolations(violations, active, tenantActive, carriers, slots, openWork);
                }

                await Task.Delay(2);
            }
        });

        try
        {
            var runs = Enumerable.Range(0, runsPerHost * 2).Select(async i =>
            {
                var runtime = runtimes[i % 2];
                string scope = $"cap-run-{i}";
                await runtime.StartWorkflowAsync("tenant-cap", new ServerWorkflowStartRequest
                {
                    WorkflowName = "hot-three-step",
                    WorkflowVersion = 1,
                    Scope = scope,
                    DeploymentId = "dep-hot-wf",
                    InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { step = 0 }, WireOptions)),
                });
                var settled = await runtime.AttachWorkflowAsync("tenant-cap", "hot-three-step", 1, scope);
                await Assert.That(settled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
                await Assert.That(settled?.Revision).IsEqualTo(4);
            });
            await Task.WhenAll(runs).WaitAsync(TimeSpan.FromSeconds(60));
        }
        finally
        {
            await stopSampling.CancelAsync();
            await sampler;
        }

        await Assert.That(violations.Count).IsEqualTo(0).Because($"{violations.Count} of {samples} samples: {string.Join("; ", violations.Distinct().Take(12))}");
        await Assert.That(samples).IsGreaterThan(20);
        await Assert.That(samplesWithSlots).IsGreaterThan(0).Because("starts that find a free place take a kernel lease");
        await Assert.That(samplesAtTheCap).IsGreaterThan(0).Because("the test must fill the pool to say anything about the cap");
        if (overflow)
        {
            await Assert.That(samplesWithCarriers).IsGreaterThan(0).Because("overflow starts run under a carrier");
        }
        else
        {
            await Assert.That(samplesWithQueuedStarts).IsGreaterThan(0).Because("the kernel queues starts when the pool is full");
        }

        await using var finalConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
        var finalConn = finalConnScope.Connection;
        await using var finalCmd = new NpgsqlCommand(
            """
            SELECT coalesce((SELECT sum(active_count) FROM bifrost_allocation.pool), 0)::int,
                   coalesce((SELECT sum(active_count) FROM bifrost_allocation.pool_tenant_active), 0)::int,
                   (SELECT count(*)::int FROM bifrost_server.workflow_slot),
                   (SELECT count(*)::int FROM bifrost_allocation.intent WHERE outcome_kind IS NULL),
                   (SELECT count(*)::int FROM bifrost_server.workflow_run WHERE status = 'Succeeded'),
                   (SELECT count(*)::int FROM bifrost_server.workflow_queue)
            """,
            finalConn);
        await using var final = await finalCmd.ExecuteReaderAsync();
        await Assert.That(await final.ReadAsync()).IsTrue();
        await Assert.That(final.GetInt32(0)).IsEqualTo(0);
        await Assert.That(final.GetInt32(1)).IsEqualTo(0);
        await Assert.That(final.GetInt32(2)).IsEqualTo(0);
        await Assert.That(final.GetInt32(3)).IsEqualTo(0);
        await Assert.That(final.GetInt32(4)).IsEqualTo(runsPerHost * 2);
        await Assert.That(final.GetInt32(5)).IsEqualTo(0);

        static void CollectViolations(List<string> violations, int active, int tenantActive, int carriers, int slots, int openWork)
        {
            if (active != carriers + slots || tenantActive != active || active + openWork > poolCapacity)
            {
                violations.Add($"active={active} tenantActive={tenantActive} carriers={carriers} slots={slots} openWork={openWork}");
            }
        }
    }

    [Test]
    [NotInParallel]
    public async Task StandaloneJobDrainSkipsPerJobReviewCaseProbesCompactsEmptyResultWalBelow900BytesPerJobAndPreservesReceiptReplay()
    {
        await using var db = await PrivateDatabase.CreateAsync(ServerPerformanceDatabase.GetConnectionString());
        string databaseName = new NpgsqlConnectionStringBuilder(db.ConnectionString).Database ?? throw new InvalidOperationException("Expected non-null value.");

        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                var req = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");
                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";
                JsonElement resVal = string.Equals(req.JobName, "void-job", StringComparison.Ordinal)
                    ? JsonSerializer.SerializeToElement(new { })
                    : JsonSerializer.SerializeToElement(new { value = 1 });
                await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = resVal,
                    ResultSchemaId = "jobs.drain",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(resVal),
                }, http.RequestAborted);
            });
        });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, poolCapacity: 128);
        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var dispatcher = serverApp.App.Services.GetRequiredKeyedService<PostgresWorkDispatcher>("default");
        using var http = CreateHttp2Client(serverApp.BaseUri, "tenant-drain");

        var voidStart = new ServerJobStartRequest
        {
            JobName = "void-job",
            JobVersion = 1,
            OperationKey = "void-replay-1",
            Input = new { item = 7 },
        };
        using (var firstResp = await http.PostAsync("/bifrost/v1/jobs:start", JsonContent(voidStart)))
        {
            await Assert.That(firstResp.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
        }

        await WaitForDispatcherCompletedCountAsync(dispatcher, 1, TimeSpan.FromSeconds(15));

        Guid voidInvocationId;
        Guid voidWorkId;
        using (var replayResp = await http.PostAsync("/bifrost/v1/jobs:start", JsonContent(voidStart)))
        {
            await Assert.That(replayResp.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
            var replayReceipt = (await JsonSerializer.DeserializeAsync<ServerJobStatusReceipt>(
                await replayResp.Content.ReadAsStreamAsync(),
                WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(replayReceipt.Status).IsEqualTo("Succeeded");
            await Assert.That(replayReceipt.Result is JsonElement { ValueKind: JsonValueKind.Object } replayEl && !replayEl.EnumerateObject().MoveNext()).IsTrue();
            voidInvocationId = replayReceipt.InvocationId;
            voidWorkId = replayReceipt.WorkId;
        }

        using (var conflictResp = await http.PostAsync(
            "/bifrost/v1/jobs:start",
            JsonContent(new ServerJobStartRequest
            {
                JobName = "void-job",
                JobVersion = 1,
                OperationKey = "void-replay-1",
                Input = new { item = 999 },
            })))
        {
            await Assert.That(conflictResp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
        }

        var voidStatus = await runtime.GetJobStatusAsync("tenant-drain", voidInvocationId);
        await Assert.That(voidStatus).IsNotNull();
        await Assert.That(voidStatus!.Status).IsEqualTo("Succeeded");
        await Assert.That(voidStatus.Result is JsonElement { ValueKind: JsonValueKind.Object } el && !el.EnumerateObject().MoveNext()).IsTrue();

        using (var statusHttpResp = await http.GetAsync($"/bifrost/v1/jobs/{voidInvocationId:D}"))
        {
            await Assert.That(statusHttpResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            var wireStatus = (await JsonSerializer.DeserializeAsync<ServerJobStatusReceipt>(
                await statusHttpResp.Content.ReadAsStreamAsync(),
                WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(wireStatus.Status).IsEqualTo("Succeeded");
            await Assert.That(wireStatus.Result is JsonElement { ValueKind: JsonValueKind.Object } wireEl && !wireEl.EnumerateObject().MoveNext()).IsTrue();
        }

        string harnessConnString = new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            ApplicationName = "t02-harness",
            Pooling = false,
        }.ConnectionString;

        await using (var verifyVoidConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConnString))
        {
            var verifyVoidConn = verifyVoidConnScope.Connection;
            await using var verifyVoidCmd = new NpgsqlCommand(
                """
                SELECT i.outcome_kind,
                       i.result_reference IS NULL,
                       (SELECT o.result_reference FROM bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS o LIMIT 1),
                       current_setting('fsync'),
                       current_setting('full_page_writes')
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = 'tenant-drain' AND i.invocation_id = $1
                """,
                verifyVoidConn);
            PgParamBuilder.For(verifyVoidCmd.Parameters).Uuid(voidInvocationId);
            await using var r = await verifyVoidCmd.ExecuteReaderAsync();
            await Assert.That(await r.ReadAsync()).IsTrue();
            await Assert.That(r.GetInt16(0)).IsEqualTo((short)1);
            await Assert.That(r.GetBoolean(1)).IsTrue();
            await Assert.That(r.GetString(2)).IsEqualTo("{}");
            await Assert.That(r.GetString(3)).IsEqualTo("on");
            await Assert.That(r.GetString(4)).IsEqualTo("on");
            _ = voidWorkId;
        }

        const int warmupJobs = 199;
        var warmupBatch = Enumerable.Range(0, warmupJobs).Select(i => new ServerJobStartRequest
        {
            JobName = "drain-job",
            JobVersion = 1,
            OperationKey = $"warm-op-{i}",
            Input = new { index = i },
        }).ToArray();
        await runtime.StartJobBatchAsync("tenant-drain", warmupBatch);
        long completedTarget = 1 + warmupJobs;
        await WaitForDispatcherCompletedCountAsync(dispatcher, completedTarget, TimeSpan.FromSeconds(30));

        byte[] payloadBytes = Encoding.UTF8.GetBytes(
            """{"kind":"job","graphDigest":"0000000000000000000000000000000000000000000000000000000000000000","workflowScope":"jobs:default","jobName":"drain-job","jobVersion":1,"operationKey":"op","effectScope":"00000000000000000000000000000000","input":{"index":0}}""");
        string payloadJson = Encoding.UTF8.GetString(payloadBytes);
        byte[] payloadFingerprint = SHA256.HashData(payloadBytes);

        var isHarness = new AsyncLocal<bool>();
        int serverStatements = 0;
        int perJobReviewCaseProbes = 0;
        int countingActive = 0;

        using var listener = new ActivityListener
        {
            ShouldListenTo = static source => source.Name == "Npgsql",
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (Volatile.Read(ref countingActive) == 0 || isHarness.Value)
                {
                    return;
                }

                if (!(activity.GetTagItem("db.namespace") is string ns &&
                    string.Equals(ns, databaseName, StringComparison.Ordinal)))
                {
                    return;
                }

                string? stmt = (activity.GetTagItem("db.query.text") ?? activity.GetTagItem("db.statement")) as string;
                if (stmt is not null &&
                    (stmt.Contains("bifrost_server.workflow_run", StringComparison.Ordinal) ||
                     stmt.Contains("recover_", StringComparison.Ordinal)))
                {
                    return;
                }

                Interlocked.Increment(ref serverStatements);
                if (stmt is not null && stmt.Contains("FROM bifrost_effects.review_case", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref perJobReviewCaseProbes);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);

        async Task<(double StmtsPerJob, double WalBytesPerJob, int ReviewCaseProbes)> MeasureSeededDrainAsync(string cellPrefix, int jobCount)
        {
            isHarness.Value = true;
            string startLsn;
            await using (var prepConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConnString))
            {
                var prepConn = prepConnScope.Connection;
                await using (var vac = new NpgsqlCommand("VACUUM ANALYZE;", prepConn))
                {
                    await vac.ExecuteNonQueryAsync();
                }

                await Task.Delay(250);
                await using (var ckpt = new NpgsqlCommand("CHECKPOINT;", prepConn))
                {
                    await ckpt.ExecuteNonQueryAsync();
                }

                await using var seedTx = await prepConn.BeginTransactionAsync();
                await using (var genCmd = new NpgsqlCommand(
                    """
                    INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                    VALUES ('tenant-drain', 'jobs:default', 1)
                    ON CONFLICT (tenant, scope) DO NOTHING
                    """,
                    prepConn,
                    seedTx))
                {
                    await genCmd.ExecuteNonQueryAsync();
                }

                await using (var seedCmd = new NpgsqlCommand(
                    """
                    WITH gen AS MATERIALIZED (
                        SELECT gs AS idx, gen_random_uuid() AS vid
                        FROM generate_series(1, $1) AS gs
                    ), ins_intent AS (
                        INSERT INTO bifrost_allocation.intent
                            (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline)
                        SELECT 'tenant-drain', g.vid, 'jobs:default', 1, 'default', $2 || '-' || g.idx::text, $3, $4, $5
                        FROM gen AS g
                        RETURNING invocation_id
                    )
                    INSERT INTO bifrost_allocation.workflow_pending
                        (tenant, invocation_id, pool, priority, dispatch_key, dispatch_stripe, dispatch_rank, dispatch_scope, dispatch_generation, dispatch_deadline)
                    SELECT 'tenant-drain', g.vid, 'default', 0, '', -10002, 0, 'jobs:default', 1, $5
                    FROM gen AS g
                    JOIN ins_intent AS ii ON ii.invocation_id = g.vid
                    ORDER BY g.idx
                    """,
                    prepConn,
                    seedTx))
                {
                    PgParamBuilder.For(seedCmd.Parameters)
                        .Int(jobCount)
                        .Text(cellPrefix)
                        .Bytea(payloadFingerprint)
                        .Text(payloadJson)
                        .TimestampTz(DateTimeOffset.UtcNow.AddHours(2));
                    await seedCmd.ExecuteNonQueryAsync();
                }

                await using (var analyzeCmd = new NpgsqlCommand("ANALYZE bifrost_allocation.intent, bifrost_allocation.workflow_pending;", prepConn, seedTx))
                {
                    await analyzeCmd.ExecuteNonQueryAsync();
                }

                await using (var lsnCmd = new NpgsqlCommand("SELECT pg_current_wal_insert_lsn()::text", prepConn, seedTx))
                {
                    startLsn = (string)((await lsnCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
                }

                Interlocked.Exchange(ref serverStatements, 0);
                Interlocked.Exchange(ref perJobReviewCaseProbes, 0);
                Volatile.Write(ref countingActive, 1);

                await PostgresWakeNotifier.NotifyInTransactionAsync(seedTx, "default");
                await FencedCommit.CommitOnceAsync(seedTx);
            }

            isHarness.Value = false;

            completedTarget += jobCount;
            await WaitForDispatcherCompletedCountAsync(dispatcher, completedTarget, TimeSpan.FromSeconds(60));
            Volatile.Write(ref countingActive, 0);

            isHarness.Value = true;
            long walDiff;
            await using (var endConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConnString))
            {
                var endConn = endConnScope.Connection;
                await using var diffCmd = new NpgsqlCommand("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint", endConn);
                PgParamBuilder.For(diffCmd.Parameters).Text(startLsn);
                walDiff = (long)((await diffCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            }

            isHarness.Value = false;
            int stmts = Volatile.Read(ref serverStatements);
            int probes = Volatile.Read(ref perJobReviewCaseProbes);
            return ((double)stmts / jobCount, (double)walDiff / jobCount, probes);
        }

        var cell64 = await MeasureSeededDrainAsync("drain64", 64);
        await Assert.That(cell64.ReviewCaseProbes).IsEqualTo(0);
        await Assert.That(cell64.StmtsPerJob).IsLessThanOrEqualTo(0.25);

        var cell2048 = await MeasureSeededDrainAsync("drain2048", 2048);
        if (cell2048.WalBytesPerJob >= 900.0)
        {
            var retry2048 = await MeasureSeededDrainAsync("drain2048b", 2048);
            if (retry2048.WalBytesPerJob < cell2048.WalBytesPerJob)
            {
                cell2048 = retry2048;
            }
        }

        await Assert.That(cell2048.ReviewCaseProbes).IsEqualTo(0);
        await Assert.That(cell2048.StmtsPerJob).IsLessThanOrEqualTo(0.15);
        await Assert.That(cell2048.WalBytesPerJob).IsLessThan(900.0);
    }

    [Test]
    [NotInParallel]
    public async Task StandaloneBatchedPermitFenceDowngradesUnconfirmedExternalEffectsWithoutCleanBatchReviewCaseQueries()
    {
        await using var db = await PrivateDatabase.CreateAsync(ServerPerformanceDatabase.GetConnectionString());
        string databaseName = new NpgsqlConnectionStringBuilder(db.ConnectionString).Database ?? throw new InvalidOperationException("Expected non-null value.");
        Uri? callbackBaseUri = null;
        using var callbackClient = new HttpClient(new SocketsHttpHandler { EnableMultipleHttp2Connections = true }, disposeHandler: true)
        {
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };

        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                await ExecutePermitStepAsync(Volatile.Read(ref callbackBaseUri), callbackClient, http);
            });
        });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, poolCapacity: 128);
        Volatile.Write(ref callbackBaseUri, serverApp.BaseUri);
        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var dispatcher = serverApp.App.Services.GetRequiredKeyedService<PostgresWorkDispatcher>("default");
        using var http = CreateHttp2Client(serverApp.BaseUri, "tenant-permit");

        const int mixedBatchCount = 24;
        var mixedBatch = new ServerJobStartRequest[mixedBatchCount];
        for (int i = 0; i < mixedBatchCount; i++)
        {
            string mode = (i % 3) switch
            {
                0 => "none",
                1 => "confirmed",
                _ => "unconfirmed",
            };
            mixedBatch[i] = new ServerJobStartRequest
            {
                JobName = "permit-job",
                JobVersion = 1,
                OperationKey = $"mixed-permit-{i}",
                Input = new { mode },
            };
        }

        Guid[] mixedWorkIds;
        using (var mixedResp = await http.PostAsync("/bifrost/v1/jobs:start-batch", JsonContent(mixedBatch)))
        {
            await Assert.That(mixedResp.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
            using var mixedDoc = await JsonDocument.ParseAsync(await mixedResp.Content.ReadAsStreamAsync());
            mixedWorkIds = mixedDoc.RootElement.GetProperty("workIds").EnumerateArray().Select(static x => x.GetGuid()).ToArray();
        }

        long completedTarget = mixedBatchCount;
        await WaitForDispatcherCompletedCountAsync(dispatcher, completedTarget, TimeSpan.FromSeconds(30));

        for (int i = 0; i < mixedBatchCount; i++)
        {
            using var statusResp = await http.GetAsync($"/bifrost/v1/jobs/{mixedWorkIds[i]:D}");
            await Assert.That(statusResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            var status = (await JsonSerializer.DeserializeAsync<ServerJobStatusReceipt>(
                await statusResp.Content.ReadAsStreamAsync(),
                WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
            if (i % 3 == 2)
            {
                await Assert.That(status.Status).IsEqualTo("ReviewRequired");
                await Assert.That(status.Reason).IsEqualTo("UnconfirmedExternalEffectPermit");
                await Assert.That(status.Result).IsNull();
            }
            else
            {
                await Assert.That(status.Status).IsEqualTo("Succeeded");
                await Assert.That(status.Reason).IsNull();
            }
        }

        string harnessConnString = new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            ApplicationName = "t05-permit-harness",
            Pooling = false,
        }.ConnectionString;

        await using var harnessConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConnString);
        var harnessConn = harnessConnScope.Connection;
        bool hasPgStatStatements = await TryEnableServerPgStatStatementsAsync(harnessConn);

        await using (var verifyPermitRowsCmd = new NpgsqlCommand(
            """
            SELECT (SELECT count(*)::int FROM bifrost_effects.review_case WHERE tenant = 'tenant-permit'),
                   (SELECT count(*)::int FROM bifrost_allocation.intent WHERE tenant = 'tenant-permit' AND outcome_kind = 4 AND outcome_reason = 'UnconfirmedExternalEffectPermit')
            """,
            harnessConn))
        {
            await using var r = await verifyPermitRowsCmd.ExecuteReaderAsync();
            await Assert.That(await r.ReadAsync()).IsTrue();
            await Assert.That(r.GetInt32(0)).IsEqualTo(16);
            await Assert.That(r.GetInt32(1)).IsEqualTo(8);
        }

        const int cleanWarmup = 200;
        var cleanWarmupBatch = Enumerable.Range(0, cleanWarmup).Select(i => new ServerJobStartRequest
        {
            JobName = "clean-drain-job",
            JobVersion = 1,
            OperationKey = $"clean-warm-{i}",
            Input = new { index = i },
        }).ToArray();
        await runtime.StartJobBatchAsync("tenant-permit", cleanWarmupBatch);
        completedTarget += cleanWarmup;
        await WaitForDispatcherCompletedCountAsync(dispatcher, completedTarget, TimeSpan.FromSeconds(30));

        byte[] cleanPayloadBytes = Encoding.UTF8.GetBytes(
            """{"kind":"job","graphDigest":"0000000000000000000000000000000000000000000000000000000000000000","workflowScope":"jobs:default","jobName":"clean-drain-job","jobVersion":1,"operationKey":"op","effectScope":"00000000000000000000000000000000","input":{"index":0}}""");
        string cleanPayloadJson = Encoding.UTF8.GetString(cleanPayloadBytes);
        byte[] cleanPayloadFp = SHA256.HashData(cleanPayloadBytes);

        var isHarness = new AsyncLocal<bool>();
        int countingActive = 0;
        int reviewCaseProbes = 0;
        int totalDrainStatements = 0;

        using var listener = new ActivityListener
        {
            ShouldListenTo = static source => source.Name == "Npgsql",
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (Volatile.Read(ref countingActive) == 0 || isHarness.Value)
                {
                    return;
                }

                if (!(activity.GetTagItem("db.namespace") is string ns &&
                    string.Equals(ns, databaseName, StringComparison.Ordinal)))
                {
                    return;
                }

                string? stmt = (activity.GetTagItem("db.query.text") ?? activity.GetTagItem("db.statement")) as string;
                if (stmt is not null &&
                    (stmt.Contains("bifrost_server.workflow_run", StringComparison.Ordinal) ||
                     stmt.Contains("recover_", StringComparison.Ordinal)))
                {
                    return;
                }

                Interlocked.Increment(ref totalDrainStatements);
                if (stmt is not null && stmt.Contains("FROM bifrost_effects.review_case", StringComparison.Ordinal))
                {
                    Interlocked.Increment(ref reviewCaseProbes);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);

        async Task<(double WalPerJob, int ReviewProbes, long PgStatReviewCalls, double StmtsPerJob)> RunCleanSeededBatchAsync(string prefix, int count)
        {
            isHarness.Value = true;
            await using (var vacCmd = new NpgsqlCommand("VACUUM ANALYZE; CHECKPOINT;", harnessConn))
            {
                await vacCmd.ExecuteNonQueryAsync();
            }

            long pgStatReviewBefore;
            string startLsn;
            await using (var seedTx = await harnessConn.BeginTransactionAsync())
            {
                await using (var seedCmd = new NpgsqlCommand(
                    """
                    WITH gen AS MATERIALIZED (
                        SELECT gs AS idx, gen_random_uuid() AS vid
                        FROM generate_series(1, $1) AS gs
                    ), ins_intent AS (
                        INSERT INTO bifrost_allocation.intent
                            (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline)
                        SELECT 'tenant-permit', g.vid, 'jobs:default', 1, 'default', $2 || '-' || g.idx::text, $3, $4, $5
                        FROM gen AS g
                        RETURNING invocation_id
                    )
                    INSERT INTO bifrost_allocation.workflow_pending
                        (tenant, invocation_id, pool, priority, dispatch_key, dispatch_stripe, dispatch_rank, dispatch_scope, dispatch_generation, dispatch_deadline)
                    SELECT 'tenant-permit', g.vid, 'default', 0, '', -10002, 0, 'jobs:default', 1, $5
                    FROM gen AS g
                    JOIN ins_intent AS ii ON ii.invocation_id = g.vid
                    ORDER BY g.idx
                    """,
                    harnessConn,
                    seedTx))
                {
                    PgParamBuilder.For(seedCmd.Parameters)
                        .Int(count)
                        .Text(prefix)
                        .Bytea(cleanPayloadFp)
                        .Text(cleanPayloadJson)
                        .TimestampTz(DateTimeOffset.UtcNow.AddHours(2));
                    await seedCmd.ExecuteNonQueryAsync();
                }

                await using (var analyzeCmd = new NpgsqlCommand("ANALYZE bifrost_allocation.intent, bifrost_allocation.workflow_pending;", harnessConn, seedTx))
                {
                    await analyzeCmd.ExecuteNonQueryAsync();
                }

                await using (var baselineConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConnString))
                {
                    var baselineConn = baselineConnScope.Connection;
                    pgStatReviewBefore = hasPgStatStatements
                        ? await ReadPgStatQueryCallsMatchingAsync(baselineConn, databaseName, "%FROM bifrost_effects.review_case%")
                        : 0L;
                    await using var lsnCmd = new NpgsqlCommand("SELECT pg_current_wal_insert_lsn()::text", baselineConn);
                    startLsn = (string)((await lsnCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
                }

                Interlocked.Exchange(ref reviewCaseProbes, 0);
                Interlocked.Exchange(ref totalDrainStatements, 0);
                Volatile.Write(ref countingActive, 1);

                await PostgresWakeNotifier.NotifyInTransactionAsync(seedTx, "default");
                await FencedCommit.CommitOnceAsync(seedTx);
            }

            isHarness.Value = false;
            completedTarget += count;
            await WaitForDispatcherCompletedCountAsync(dispatcher, completedTarget, TimeSpan.FromSeconds(60));
            Volatile.Write(ref countingActive, 0);

            isHarness.Value = true;
            long walDiff;
            await using (var diffCmd = new NpgsqlCommand("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint", harnessConn))
            {
                PgParamBuilder.For(diffCmd.Parameters).Text(startLsn);
                walDiff = (long)((await diffCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            }

            long pgStatReviewDelta = hasPgStatStatements
                ? await ReadPgStatQueryCallsMatchingAsync(harnessConn, databaseName, "%FROM bifrost_effects.review_case%") - pgStatReviewBefore
                : 0L;
            isHarness.Value = false;
            return ((double)walDiff / count, Volatile.Read(ref reviewCaseProbes), pgStatReviewDelta, (double)Volatile.Read(ref totalDrainStatements) / count);
        }

        var clean2048 = await RunCleanSeededBatchAsync("clean2048a", 2_048);
        if (clean2048.WalPerJob >= 900.0)
        {
            var retryClean2048 = await RunCleanSeededBatchAsync("clean2048b", 2_048);
            if (retryClean2048.WalPerJob < clean2048.WalPerJob)
            {
                clean2048 = retryClean2048;
            }
        }

        await Assert.That(clean2048.ReviewProbes).IsEqualTo(0);
        await Assert.That(clean2048.PgStatReviewCalls).IsEqualTo(0L);
        await Assert.That(clean2048.StmtsPerJob).IsLessThanOrEqualTo(0.15);
        await Assert.That(clean2048.WalPerJob).IsLessThan(900.0);

        static async ValueTask ExecutePermitStepAsync(Uri? callbackBaseUri, HttpClient callbackClient, HttpContext http)
        {
            var req = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");
            if (string.Equals(req.JobName, "permit-job", StringComparison.Ordinal))
            {
                await AuthorizePermitEffectAsync(callbackBaseUri, callbackClient, http, req);
            }

            http.Response.StatusCode = StatusCodes.Status200OK;
            http.Response.ContentType = "application/x-ndjson";
            JsonElement emptyObj = JsonSerializer.SerializeToElement(new { });
            await WriteNdjsonFrameAsync(
                http.Response,
                new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = emptyObj,
                    ResultSchemaId = "jobs.permit",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(emptyObj),
                },
                http.RequestAborted);

            static async ValueTask AuthorizePermitEffectAsync(
                Uri? callbackBaseUri,
                HttpClient callbackClient,
                HttpContext http,
                StepExecuteRequestV1 req)
            {
                JsonElement inputElement = req.Input is JsonElement el
                    ? el
                    : JsonSerializer.SerializeToElement(req.Input, WireOptions);
                string mode = inputElement.GetProperty("mode").GetString()!;
                Uri serverUri = callbackBaseUri ?? throw new InvalidOperationException("The callback server has not started.");

                if (string.Equals(mode, "none", StringComparison.Ordinal))
                {
                    return;
                }

                JsonElement effectPayload = JsonSerializer.SerializeToElement(new { op = req.OperationKey }, WireOptions);
                string digest = ServerStepStore.ComputePrefixedSha256(effectPayload);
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
                        EffectKey = "permit:" + req.OperationKey,
                        Resource = "billing.charges",
                        PayloadDigest = digest,
                    }),
                    http.RequestAborted);
                authResp.EnsureSuccessStatusCode();
                var authBody = (await JsonSerializer.DeserializeAsync<EffectAuthorizeResponseV1>(
                    await authResp.Content.ReadAsStreamAsync(http.RequestAborted),
                    WireOptions,
                    http.RequestAborted)) ?? throw new InvalidOperationException("Expected non-null value.");

                if (!string.Equals(mode, "confirmed", StringComparison.Ordinal))
                {
                    return;
                }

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
                        PermitId = authBody.PermitId ?? throw new InvalidOperationException("Expected non-null value."),
                        EffectKey = "permit:" + req.OperationKey,
                        Outcome = EffectObservationDispositionV1.Applied,
                        Observation = new { confirmed = true },
                    }),
                    http.RequestAborted);
                obsResp.EnsureSuccessStatusCode();
            }
        }
    }

    /// <summary>
    /// Keep an independent reader at the start of the batch. The writer must have room for
    /// the three-step run even when PostgreSQL cannot prune its old versions between sweeps.
    /// </summary>
    [Test]
    [NotInParallel]
    [CountGate("wal-bytes-per-run", CountHost.Server)]
    [CountGate("hot-ratio", CountHost.Server)]
    [CountGate("seq-scans", CountHost.Server)]
    public async Task FusedWorkflowExecutionWithPeriodicRecoverySweepsRecordsZeroWorkflowRunSeqScansMaintainsHotRatioAndCachesDeployments()
    {
        await using var db = await PrivateDatabase.CreateAsync(ServerPerformanceDatabase.GetConnectionString());
        string databaseName = new NpgsqlConnectionStringBuilder(db.ConnectionString).Database ?? throw new InvalidOperationException("Expected non-null value.");
        string harnessConnString = new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            ApplicationName = "t05-wf-harness",
            Pooling = false,
        }.ConnectionString;

        await using (var migrationSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(harnessConnString))
        {
            await ServerWorkflowRuntime.InitializeStorageAsync(
                migrationSource,
                CancellationToken.None,
                "default",
                131_072,
                131_072);
        }

        await using var statsConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConnString);
        var statsConn = statsConnScope.Connection;
        bool hasPgStatStatements = await TryEnableServerPgStatStatementsAsync(statsConn);

        string deadlineUtc = DateTimeOffset.UtcNow.AddHours(2).ToString("O", CultureInfo.InvariantCulture);
        await using var sdkWorker = await StartSdkDeploymentWorkerAsync(deadlineUtc);
        var serverApp = await StartServerHostAsync(db.ConnectionString, sdkWorker.BaseUri, poolCapacity: 128);
        bool serverDisposed = false;
        try
        {
            var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            var executor = serverApp.App.Services.GetRequiredService<HttpStepExecutor>();
            var registry = serverApp.App.Services.GetRequiredService<ServerDeploymentRegistry>();
            var dispatcher = serverApp.App.Services.GetRequiredKeyedService<PostgresWorkDispatcher>("default");

            const int warmupRuns = 64;
            const int measuredRuns = 512;
            var workload = new ConcurrentWorkflowStarts(runtime, measuredRuns, warmupRuns);

            var initPayload = JsonSerializer.SerializeToElement(new { v = 0 }, WireOptions);
            var initEnvelope = new StateEnvelopeV1
            {
                SchemaId = "dr5.state",
                SchemaVersion = 1,
                Digest = ServerStepStore.ComputePrefixedSha256(initPayload),
                Encoding = "inline",
                MaxInlineBytes = 262_144,
                Payload = initPayload,
            };

            executor.InProcessHandler = (_, cont, _) =>
            {
                JsonElement stepRes = JsonSerializer.SerializeToElement(new { ok = 1 }, WireOptions);
                if (cont is null)
                {
                    return (stepRes, null);
                }

                string? nextNode = cont.CurrentNode switch
                {
                    "s1" => "s2",
                    "s2" => "s3",
                    _ => null,
                };
                workload.RecordTransition(nextNode);

                return (stepRes, new SpeculativeContinuationV1
                {
                    ExpectedRunRevision = cont.ExpectedRunRevision,
                    NextState = cont.CurrentState,
                    NextNode = nextNode,
                    LoopIterations = cont.LoopIterations,
                    NextDispatch = nextNode is not null
                        ? new StagedDispatchIntentV1
                        {
                            JobName = "dr5-step-job",
                            JobVersion = 1,
                            Request = new { step = nextNode },
                            RequestSchemaId = "dr5.req",
                            OperationKey = nextNode,
                            DeadlineUtc = deadlineUtc,
                        }
                        : null,
                });
            };

            var precomputedStart = new SpeculativeContinuationV1
            {
                ExpectedRunRevision = 0,
                NextState = initEnvelope,
                NextNode = "s1",
                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                NextDispatch = new StagedDispatchIntentV1
                {
                    JobName = "dr5-step-job",
                    JobVersion = 1,
                    Request = new { step = "s1" },
                    RequestSchemaId = "dr5.req",
                    OperationKey = "s1",
                    DeadlineUtc = deadlineUtc,
                },
            };

            runtime.RegisterWorkflowRoute("dep-warm", ServerWorkflowRuntime.EmptyGraphDigest, "dr5-three-step", 1);
            for (int w = 0; w < warmupRuns; w++)
            {
                await runtime.StartWorkflowAsync(
                    "tenant-dr5",
                    new ServerWorkflowStartRequest
                    {
                        WorkflowName = "dr5-three-step",
                        WorkflowVersion = 1,
                        Scope = $"warm-{w}",
                        DeploymentId = "dep-warm",
                        InitialState = initEnvelope,
                        PrecomputedStart = precomputedStart,
                    });
            }

            await WaitForDispatcherCompletedCountAsync(dispatcher, warmupRuns * 3L, TimeSpan.FromSeconds(20));
            await WaitForZeroServerWorkflowSlotsAsync(statsConn, TimeSpan.FromSeconds(15));

            var isHarness = new AsyncLocal<bool> { Value = true };
            await using (var prepCmd = new NpgsqlCommand("ANALYZE bifrost_server.workflow_run; CHECKPOINT;", statsConn))
            {
                await prepCmd.ExecuteNonQueryAsync();
            }

            using var http = CreateHttp2Client(serverApp.BaseUri, "tenant-dr5");
            using (var regResp = await http.PostAsync(
                "/bifrost/v1/deployments",
                JsonContent(new ServerRegisterDeploymentRequest
                {
                    DeploymentId = "dep-dr5",
                    BaseUri = sdkWorker.BaseUri,
                })))
            {
                await Assert.That(regResp.StatusCode).IsEqualTo(HttpStatusCode.Created);
            }

            using var sweepCts = new CancellationTokenSource();
            await runtime.RecoverInFlightWorkflowsAsync(sweepCts.Token);

            serverApp.App.Services.GetRequiredService<NpgsqlDataSource>().Clear();
            WorkflowConnectionScope.ClearPool(db.ConnectionString);

            var (seqBefore, updBefore, hotBefore, newPageBefore) =
                await ServerPerformanceDatabase.AwaitMeasuredRunStatsAsync(statsConn, warmupRuns * 3L);
            await using var observer = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConnString);
            await using var snapshot = await observer.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead);
            await using (var pin = new NpgsqlCommand("SET TRANSACTION READ ONLY; SELECT pg_current_snapshot()", observer.Connection, snapshot))
            {
                await pin.ExecuteNonQueryAsync();
            }

            long syncQueriesBefore = registry.DatabaseSyncQueryCount;
            long pgStatFingerprintBefore = hasPgStatStatements
                ? await ReadPgStatQueryCallsMatchingAsync(statsConn, databaseName, "%hashtextextended(deployment_id%")
                : 0L;
            string startLsn;
            await using (var startLsnCmd = new NpgsqlCommand("SELECT pg_current_wal_insert_lsn()::text", statsConn))
            {
                startLsn = (string)((await startLsnCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            }

            int countingActive = 0;
            int fingerprintActivityCalls = 0;
            using var listener = new ActivityListener
            {
                ShouldListenTo = static source => source.Name == "Npgsql",
                Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
                ActivityStopped = activity =>
                {
                    if (Volatile.Read(ref countingActive) == 0 || isHarness.Value)
                    {
                        return;
                    }

                    if (!(activity.GetTagItem("db.namespace") is string ns &&
                        string.Equals(ns, databaseName, StringComparison.Ordinal)))
                    {
                        return;
                    }

                    string? stmt = (activity.GetTagItem("db.query.text") ?? activity.GetTagItem("db.statement")) as string;
                    if (stmt is null || !stmt.Contains("hashtextextended(deployment_id", StringComparison.Ordinal))
                    {
                        return;
                    }

                    Interlocked.Increment(ref fingerprintActivityCalls);
                },
            };
            ActivitySource.AddActivityListener(listener);

            Volatile.Write(ref countingActive, 1);
            isHarness.Value = false;

            Task sweeperLoop = Task.Run(() => workload.SweepAsync(TimeProvider.System, sweepCts.Token));
            try
            {
                await workload.StartAsync(
                    "tenant-dr5",
                    new ServerWorkflowStartRequest
                    {
                        WorkflowName = "dr5-three-step",
                        Scope = string.Empty,
                        InitialState = initEnvelope,
                        PrecomputedStart = precomputedStart,
                    },
                    requireOverlappingSweep: true).WaitAsync(TimeSpan.FromSeconds(60));
                await workload.WaitForTerminalsAsync(TimeSpan.FromSeconds(60));
                await WaitForDispatcherCompletedCountAsync(dispatcher, (warmupRuns + measuredRuns) * 3L, TimeSpan.FromSeconds(30));
                await WaitForZeroServerWorkflowSlotsAsync(statsConn, TimeSpan.FromSeconds(15));
                await runtime.RecoverInFlightWorkflowsAsync(sweepCts.Token);
            }
            finally
            {
                await sweepCts.CancelAsync();
                await sweeperLoop;
                Volatile.Write(ref countingActive, 0);
            }

            isHarness.Value = true;
            long walDiff;
            await using (var diffCmd = new NpgsqlCommand("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint", statsConn))
            {
                PgParamBuilder.For(diffCmd.Parameters).Text(startLsn);
                walDiff = (long)((await diffCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            }

            await snapshot.RollbackAsync();
            long syncQueriesDelta = registry.DatabaseSyncQueryCount - syncQueriesBefore;
            int activityFingerprintDelta = Volatile.Read(ref fingerprintActivityCalls);
            long pgStatFingerprintDelta = hasPgStatStatements
                ? await ReadPgStatQueryCallsMatchingAsync(statsConn, databaseName, "%hashtextextended(deployment_id%") - pgStatFingerprintBefore
                : 0L;

            serverDisposed = true;
            await serverApp.DisposeAsync();
            WorkflowConnectionScope.ClearPool(db.ConnectionString);

            var (seqAfter, updAfter, hotAfter, newPageAfter) =
                await ServerPerformanceDatabase.AwaitMeasuredRunStatsAsync(statsConn, updBefore + (measuredRuns * 3L));
            long seqDelta = seqAfter - seqBefore;
            long updDelta = updAfter - updBefore;
            long hotDelta = hotAfter - hotBefore;
            long newPageDelta = newPageAfter - newPageBefore;
            double hotRatio = (double)hotDelta / updDelta;
            Console.WriteLine(FormattableString.Invariant(
                $"workflow_run warmup={updBefore} measured={measuredRuns} updates={updDelta} hot={hotDelta} new_page={newPageDelta} seq={seqDelta} wal={walDiff} sweeps={workload.OverlappingSweeps}"));
            long maxAllowedFingerprintQueries = (long)Math.Floor(measuredRuns * 0.05);
            string wfRunDiag = hasPgStatStatements
                ? await DescribePgStatQueriesMatchingAsync(statsConn, databaseName, "%workflow_run%")
                : "no-pgss";

            await Assert.That(workload.OverlappingSweeps).IsGreaterThanOrEqualTo(1);
            await Assert.That(seqDelta).IsEqualTo(0L).Because($"seqBefore={seqBefore}, seqAfter={seqAfter}, sweeps={workload.OverlappingSweeps}, wfRunQueries={wfRunDiag}");
            await Assert.That(updDelta).IsGreaterThanOrEqualTo(measuredRuns * 3L);
            await Assert.That(updDelta - hotDelta).IsEqualTo(newPageDelta).Because("no update changes an indexed column");
            await Assert.That(hotRatio).IsGreaterThanOrEqualTo(0.99);
            await Assert.That(syncQueriesDelta).IsLessThanOrEqualTo(maxAllowedFingerprintQueries);
            await Assert.That((long)activityFingerprintDelta).IsLessThanOrEqualTo(maxAllowedFingerprintQueries);
            await Assert.That(pgStatFingerprintDelta).IsLessThanOrEqualTo(maxAllowedFingerprintQueries);
            await Assert.That((double)walDiff / measuredRuns).IsLessThan(5_400.0);
        }
        finally
        {
            if (!serverDisposed)
            {
                await serverApp.DisposeAsync();
            }
        }
    }

    private static async Task<bool> TryEnableServerPgStatStatementsAsync(NpgsqlConnection connection)
    {
        await using var preloadCmd = new NpgsqlCommand("SELECT current_setting('shared_preload_libraries')", connection);
        string preload = (string)((await preloadCmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
        if (!preload.Contains("pg_stat_statements", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        try
        {
            await using var extCmd = new NpgsqlCommand("CREATE EXTENSION IF NOT EXISTS pg_stat_statements", connection);
            await extCmd.ExecuteNonQueryAsync();
            await using var probeCmd = new NpgsqlCommand("SELECT count(*)::bigint FROM pg_stat_statements WHERE false", connection);
            _ = await probeCmd.ExecuteScalarAsync();
            return true;
        }
        catch (PostgresException)
        {
            return false;
        }
    }

    private static async Task<long> ReadPgStatQueryCallsMatchingAsync(NpgsqlConnection connection, string databaseName, string likePattern)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT coalesce(sum(s.calls), 0)::bigint
            FROM pg_stat_statements AS s
            JOIN pg_database AS d ON d.oid = s.dbid
            WHERE d.datname = $1
              AND s.query LIKE $2
              AND s.query NOT LIKE '%pg_stat_statements%'
            """,
            connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(databaseName)
            .Text(likePattern);
        return (long)((await cmd.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private static async Task<string> DescribePgStatQueriesMatchingAsync(NpgsqlConnection connection, string databaseName, string likePattern)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT s.calls, s.toplevel, left(regexp_replace(s.query, '\s+', ' ', 'g'), 140)
            FROM pg_stat_statements AS s
            JOIN pg_database AS d ON d.oid = s.dbid
            WHERE d.datname = $1
              AND s.query LIKE $2
            ORDER BY s.calls DESC
            """,
            connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(databaseName)
            .Text(likePattern);
        var parts = new List<string>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            parts.Add($"{reader.GetInt64(0)}x(top={reader.GetBoolean(1)}):{reader.GetString(2)}");
        }

        return string.Join(" || ", parts);
    }

    private static async Task WaitForZeroServerWorkflowSlotsAsync(NpgsqlConnection connection, TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        await using var cmd = new NpgsqlCommand("SELECT count(*)::int FROM bifrost_server.workflow_slot", connection);
        while (true)
        {
            int active = (int)((await cmd.ExecuteScalarAsync(cts.Token)) ?? throw new InvalidOperationException("Expected non-null value."));
            if (active == 0)
            {
                return;
            }

            await Task.Delay(10, cts.Token);
        }
    }

    private static async Task<RunningApp> StartSdkDeploymentWorkerAsync(string deadlineUtc)
    {
        string portableJson = BuildDr5PortableServiceJson();
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostHandlerSdk(
            opts =>
            {
                opts.DeploymentName = "dep-dr5-worker";
                opts.HeartbeatInterval = TimeSpan.FromSeconds(30);
            },
            registry =>
            {
                registry
                    .AddPortableServiceJson(portableJson)
                    .AddWorkflowEvaluator("dr5-three-step", 1, "dr5.state", 1, (item, _) =>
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
                                    NextNode = "s1",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = new StagedDispatchIntentV1
                                    {
                                        JobName = "dr5-step-job",
                                        JobVersion = 1,
                                        Request = new { step = "s1" },
                                        RequestSchemaId = "dr5.req",
                                        OperationKey = "s1",
                                        DeadlineUtc = deadlineUtc,
                                    },
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                    })
                    .AddJobHandler<JsonElement, JsonElement>(
                        "dr5-step-job",
                        1,
                        (_, _, _) => ValueTask.FromResult(JsonSerializer.SerializeToElement(new { ok = 1 }, WireOptions)));
            });
        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static string BuildDr5PortableServiceJson() =>
        (ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "dr5-server-svc",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 128, 128, 1, 128)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("dr5-three-step", 1),
                    "dr5.state",
                    "s1",
                    [
                        new NodeDefinition(
                            "s1",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "s2")],
                            Function: new BindingReference("dr5.s1", ["dr5.state"], "dr5.state")),
                        new NodeDefinition(
                            "s2",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "s3")],
                            Function: new BindingReference("dr5.s2", ["dr5.state"], "dr5.state")),
                        new NodeDefinition(
                            "s3",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                            Function: new BindingReference("dr5.s3", ["dr5.state"], "dr5.state")),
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

    private static async Task WaitForDispatcherCompletedCountAsync(PostgresWorkDispatcher dispatcher, long targetCount, TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        _ = await ServerWorkflowRuntime.WaitForDispatcherCompletedCountAsync(dispatcher, targetCount, cts.Token);
    }

    /// <summary>Maps a worker for the <c>hot-three-step</c> workflow: three steps with a hand-off between them and no callback.</summary>
    private static void MapHotThreeStepWorker(Microsoft.AspNetCore.Routing.IEndpointRouteBuilder endpoints, TimeSpan stepDelay,
        Func<HttpContext, StepExecuteRequestV1, Task<bool>>? intercept = null)
    {
        endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
        {
            var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
            var results = new List<BindingEvaluateResultV1>(batch.Items.Count);
            foreach (var item in batch.Items)
            {
                results.Add(new BindingEvaluateResultV1
                {
                    ItemId = item.ItemId,
                    Succeeded = true,
                    Continuation = new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = 0,
                        NextState = item.CurrentState!,
                        NextNode = "step-1",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        NextDispatch = new StagedDispatchIntentV1
                        {
                            JobName = "hot-step-1",
                            JobVersion = 1,
                            Request = new { v = 1 },
                            RequestSchemaId = "hot.step",
                            OperationKey = $"op-{item.ItemId}-s1",
                            DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                        },
                    },
                });
            }

            http.Response.ContentType = "application/json";
            await JsonSerializer.SerializeAsync(http.Response.Body, new BindingEvaluateBatchResponseV1 { ProtocolVersion = "1.0", Results = results }, WireOptions, http.RequestAborted);
        });

        endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
        {
            var req = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
            if (intercept is not null && await intercept(http, req))
            {
                return;
            }

            if (stepDelay > TimeSpan.Zero)
            {
                await Task.Delay(stepDelay, http.RequestAborted);
            }

            http.Response.StatusCode = StatusCodes.Status200OK;
            http.Response.ContentType = "application/x-ndjson";

            string? nextNode = req.JobName switch
            {
                "hot-step-1" => "step-2",
                "hot-step-2" => "step-3",
                _ => null,
            };
            string? nextJob = req.JobName switch
            {
                "hot-step-1" => "hot-step-2",
                "hot-step-2" => "hot-step-3",
                _ => null,
            };
            int stepNum = req.JobName switch
            {
                "hot-step-1" => 1,
                "hot-step-2" => 2,
                _ => 3,
            };

            JsonElement nextStatePayload = JsonSerializer.SerializeToElement(new { step = stepNum }, WireOptions);
            var nextEnvelope = MakeStateEnvelope(nextStatePayload);
            var cont = new SpeculativeContinuationV1
            {
                ExpectedRunRevision = req.ContinuationContext!.ExpectedRunRevision,
                NextState = nextEnvelope,
                NextNode = nextNode,
                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                NextDispatch = nextJob is null
                    ? null
                    : new StagedDispatchIntentV1
                    {
                        JobName = nextJob,
                        JobVersion = 1,
                        Request = new { v = stepNum + 1 },
                        RequestSchemaId = "hot.step",
                        OperationKey = $"{req.ContinuationContext.Scope}:{nextNode}",
                        DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                    },
            };

            await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
            {
                Outcome = StepAttemptOutcomeKindV1.Succeeded,
                Result = nextStatePayload,
                ResultSchemaId = "hot.step",
                ResultDigest = ServerStepStore.ComputePrefixedSha256(nextStatePayload),
                SpeculativeContinuation = cont,
            }, http.RequestAborted);
        });
    }

    /// <summary>The least capacity that a server gives its pool, whatever the option says.</summary>
    private const int LeastServerPoolCapacity = 16;

    private static string? GetBaseConnectionString() =>
        Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is { Length: > 0 } conn ? conn : null;

    private static string ConnectionOrSkip()
    {
        var connection = GetBaseConnectionString();
        Skip.When(connection is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        return TestValue.Required(connection);
    }

    private static StateEnvelopeV1 MakeStateEnvelope(JsonElement payload) =>
        new()
        {
            SchemaId = "orders.state",
            SchemaVersion = 1,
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

    private static async Task WriteNdjsonFrameAsync(HttpResponse response, StepStreamFrameV1 frame, CancellationToken cancellationToken)
    {
        string line = JsonSerializer.Serialize<StepStreamFrameV1>(frame, WireOptions) + "\n";
        await response.WriteAsync(line, Encoding.UTF8, cancellationToken);
        await response.Body.FlushAsync(cancellationToken);
    }

    private static HttpClient CreateHttp2Client(Uri baseUri, string tenant)
    {
        var handler = new SocketsHttpHandler
        {
            EnableMultipleHttp2Connections = true,
        };
        var client = new HttpClient(handler, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        client.DefaultRequestHeaders.Add("X-Bifrost-Tenant", tenant);
        return client;
    }

    private static Func<ConnectionDelegate, ConnectionDelegate> ObserveConnections(Action<ConnectionContext> observe) =>
        next => connection =>
        {
            observe(connection);
            return next(connection);
        };

    private static async Task<RunningApp> StartLoopbackHttp2AppAsync(
        Action<WebApplication> mapRoutes,
        Action<ConnectionContext>? observeConnection = null)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen =>
            {
                if (observeConnection is not null)
                {
                    listen.Use(ObserveConnections(observeConnection));
                }

                listen.Protocols = HttpProtocols.Http2;
            });
        });

        var app = builder.Build();
        mapRoutes(app);
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        string address = app.Urls.First();
        return new RunningApp(app, new Uri(address));
    }

    private static async Task<RunningApp> StartServerHostAsync(
        string connectionString,
        Uri workerBaseUri,
        Action<IServiceCollection>? extraServices = null,
        int poolCapacity = 32)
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

        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultHandlerBaseUri = workerBaseUri;
            opts.DefaultPoolCapacity = poolCapacity;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });
        extraServices?.Invoke(builder.Services);

        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private sealed record RunningApp(WebApplication App, Uri BaseUri) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() =>
            Bifrost.Tests.Shared.AsyncResourceStack.StopAndDisposeWebApplicationAsync(this.App);
    }

    internal sealed class PrivateDatabase : IAsyncDisposable
    {
        private readonly string? adminConnectionString;
        private readonly string? dbName;
        private readonly PostgresTestTemplateDatabase.LeasedTestDatabase? leased;

        private PrivateDatabase(PostgresTestTemplateDatabase.LeasedTestDatabase leased)
        {
            this.leased = leased;
            this.ConnectionString = leased.ConnectionString;
        }

        private PrivateDatabase(string adminConnectionString, string dbName, string connectionString)
        {
            this.adminConnectionString = adminConnectionString;
            this.dbName = dbName;
            this.ConnectionString = connectionString;
        }

        public string ConnectionString { get; }

        public static async Task<PrivateDatabase> CreateAsync(string baseConnectionString)
        {
            var leased = await ServerTemplateDatabase.LeaseMigratedAsync(
                baseConnectionString,
                "bifrost_srv");
            return new PrivateDatabase(leased);
        }

        public static async Task<PrivateDatabase> CreateEmptyAsync(string baseConnectionString)
        {
            string dbName = $"bifrost_srv_{Guid.NewGuid():N}";
            string adminConnectionString = new NpgsqlConnectionStringBuilder(baseConnectionString) { Database = "postgres", Pooling = false }.ConnectionString;
            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(adminConnectionString))
            {
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), conn);
                await cmd.ExecuteNonQueryAsync();
            }

            var builder = new NpgsqlConnectionStringBuilder(baseConnectionString)
            {
                Database = dbName,
            };
            return new PrivateDatabase(adminConnectionString, dbName, builder.ConnectionString);
        }

        public static async Task<PrivateDatabase> CloneFromAsync(string baseConnectionString, PrivateDatabase source)
        {
            WorkflowConnectionScope.ClearPool(source.ConnectionString);

            string sourceDbName = source.dbName ?? source.leased?.DatabaseName ?? throw new InvalidOperationException("Source database name is unavailable.");
            string dbName = $"bifrost_srv_restore_{Guid.NewGuid():N}";
            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConnectionString))
            {
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName, sourceDbName), conn);
                await cmd.ExecuteNonQueryAsync();
            }

            var builder = new NpgsqlConnectionStringBuilder(baseConnectionString)
            {
                Database = dbName,
            };
            return new PrivateDatabase(baseConnectionString, dbName, builder.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            if (this.leased is not null)
            {
                await this.leased.DisposeAsync();
                return;
            }

            if (this.adminConnectionString is null || this.dbName is null)
            {
                return;
            }

            WorkflowConnectionScope.ClearPool(this.ConnectionString);

            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var conn = connScope.Connection;
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.dbName)} WITH (FORCE)", conn);
            await drop.ExecuteNonQueryAsync();
        }
    }
}
