// =============================================================================
// <copyright file="BifrostHandlerSdkTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Shared;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Sdk.Tests;

public sealed class BifrostHandlerSdkTests
{
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
        TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
    };

    [Test]
    public async Task MeteredHandlersRejectOrdinaryDispatchAndIncompatiblePoliciesBeforeInvocation()
    {
        var key = System.Security.Cryptography.RandomNumberGenerator.GetBytes(32);
        var calls = 0;
        ValueTask<int> Handle(HandlerAttemptContext context, int input, CancellationToken token) =>
            ValueTask.FromResult(Interlocked.Increment(ref calls));
        await using var worker = await StartSdkWorkerAsync(options =>
        {
            options.DeploymentName = "metered-worker";
            options.TransportSigningKey = key;
            options.ServerBaseUri = new Uri("http://127.0.0.1:1");
        }, registry => registry
            .AddMeteredJobHandler<int, int>("metered", 1, new() { OperationPolicy = "reentry-v1", ActivationId = "active", InputSchemaId = "number", ResultSchemaId = "number" }, Handle)
            .AddJobHandler<int, int>("legacy", 1, Handle), null);
        using var client = new HttpClient(new BifrostTransportSigningHandler(new SocketsHttpHandler(), key)) { BaseAddress = worker.BaseUri };
        var request = new StepExecuteRequestV1
        {
            ProtocolVersion = "1.0",
            Tenant = "tenant",
            InvocationId = Guid.NewGuid().ToString("N"),
            WorkId = Guid.NewGuid().ToString("D"),
            EffectScope = Guid.NewGuid().ToString("N"),
            LeaseToken = "not-usable",
            Generation = 1,
            Attempt = 1,
            JobName = "metered",
            JobVersion = 1,
            OperationKey = "request",
            DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(1).ToString("O", CultureInfo.InvariantCulture),
            Input = JsonSerializer.SerializeToElement(1, WireOptions),
        };
        async Task<HttpStatusCode> PostAsync(string method, StepExecuteRequestV1 payload)
        {
            using var message = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/steps:" + method)
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                Content = JsonContent(payload),
            };
            using var reply = await client.SendAsync(message);
            return reply.StatusCode;
        }

        await Assert.That(await PostAsync("execute", request)).IsEqualTo(HttpStatusCode.Conflict);
        await Assert.That(await PostAsync("executeMetered", request)).IsEqualTo(HttpStatusCode.Conflict);
        var metered = request with { OperationPolicy = "reentry-v1", OperationActivationId = "active" };
        await Assert.That(await PostAsync("executeMetered", metered with { JobName = "legacy" })).IsEqualTo(HttpStatusCode.Conflict);
        await Assert.That(await PostAsync("executeMetered", metered with { OperationPolicy = "stale" })).IsEqualTo(HttpStatusCode.Conflict);
        await using var unsignedWorker = await StartSdkWorkerAsync(
            options => options.DeploymentName = "session-worker",
            registry => registry.AddMeteredJobHandler<int, int>("metered", 1, new() { OperationPolicy = "reentry-v1", ActivationId = "active", InputSchemaId = "number", ResultSchemaId = "number" }, Handle),
            null);
        using var unsignedClient = CreateHttp2Client(unsignedWorker.BaseUri);
        using var command = new StringContent(JsonSerializer.Serialize(request, WireOptions) + "\n");
        using var session = await unsignedClient.PostAsync("/bifrost/v1/steps:session", command);
        await Assert.That(session.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
        await Assert.That(calls).IsZero();
        await Assert.That(await PostAsync("executeMetered", metered)).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(calls).IsEqualTo(1);
    }

    [Test]
    public async Task MidStreamKillReplaysAttemptOneMemosWithZeroExtraReadsAndRejectsZombieAttemptOneMemoWrite()
    {
        string baseConn = ConnectionOrSkip();

        await using var db = await PrivateDatabase.CreateAsync(baseConn);

        int substepOneRuns = 0;
        int substepTwoRuns = 0;
        int attemptTwoReplayedMemos = 0;
        var zombieTokenTcs = new TaskCompletionSource<(string LeaseToken, string EffectScope)>(TaskCreationOptions.RunContinuationsAsynchronously);

        Uri serverUri = null!;
        await using var workerApp = await StartSdkWorkerAsync(
            configureOptions: opts =>
            {
                opts.DeploymentName = "orders-worker-v1";
                opts.HeartbeatInterval = TimeSpan.FromSeconds(1);
            },
            configureHandlers: registry =>
            {
                registry.AddJobHandler<OrderInput, OrderOutput>(
                    "process-order",
                    1,
                    async (ctx, input, ct) =>
                    {
                        int stepOneVal = await ctx.RunAsync(
                            "substep-1",
                            _ =>
                            {
                                Interlocked.Increment(ref substepOneRuns);
                                return ValueTask.FromResult(input.Amount + 10);
                            },
                            schemaId: "orders.step1",
                            cancellationToken: ct);

                        var bridged = ctx.ToJobAttemptContext();
                        var intTypeInfo = (JsonTypeInfo<int>)WireOptions.GetTypeInfo(typeof(int));
                        int bridgedVal = await bridged.RunAsync(
                            "substep-bridged",
                            intTypeInfo,
                            _ => ValueTask.FromResult(stepOneVal * 2),
                            schemaId: "orders.bridged",
                            cancellationToken: ct);

                        if (ctx.Attempt == 1)
                        {
                            zombieTokenTcs.TrySetResult((ctx.LeaseToken, ctx.EffectScope));
                            throw new IOException("Simulated mid-stream worker failure after substep-1");
                        }

                        attemptTwoReplayedMemos = ctx.StepMemoizer.ReplayedMemoCount;
                        int stepTwoVal = await ctx.RunAsync(
                            "substep-2",
                            _ =>
                            {
                                Interlocked.Increment(ref substepTwoRuns);
                                return ValueTask.FromResult(bridgedVal + 5);
                            },
                            schemaId: "orders.step2",
                            cancellationToken: ct);

                        return new OrderOutput(stepTwoVal);
                    });
            },
            resolveLateServerUri: () => serverUri);

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        serverUri = serverApp.BaseUri;
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverUri;

        Guid invocationId = Guid.CreateVersion7();
        Guid workId = Guid.CreateVersion7();
        Guid leaseAttemptOne = Guid.CreateVersion7();
        Guid leaseAttemptTwo = Guid.CreateVersion7();
        Guid effectGuid = Guid.CreateVersion7();

        await SeedActiveAllocatorLeaseAsync(db.ConnectionString, "tenant-memo", "order-scope-1", 1, invocationId, workId, leaseAttemptOne);

        var executor = serverApp.App.Services.GetRequiredService<HttpStepExecutor>();
        var reqAttemptOne = BuildExecutionRequest("tenant-memo", "order-scope-1", invocationId, workId, leaseAttemptOne, effectGuid, "process-order", new OrderInput(40));
        var outcomeOne = await executor.ExecuteCoreAsync(reqAttemptOne, attemptNumber: 1, deploymentId: null, continuationContext: null);
        await Assert.That(outcomeOne.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Failed);
        await Assert.That(substepOneRuns).IsEqualTo(1);
        await Assert.That(substepTwoRuns).IsEqualTo(0);

        var (zombieLeaseToken, zombieEffectScope) = await zombieTokenTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await RotateActiveAllocatorLeaseAsync(db.ConnectionString, "tenant-memo", invocationId, workId, leaseAttemptTwo);

        using var zombieHttpClient = CreateHttp2Client(serverApp.BaseUri);
        var zombieMemoizer = new RemoteAttemptStepMemoizer(
            "tenant-memo",
            zombieEffectScope,
            zombieLeaseToken,
            memoSnapshot: null,
            serverClient: zombieHttpClient,
            serverBaseUri: serverApp.BaseUri);

        HttpStatusCode? rejectedStatus = null;
        try
        {
            await zombieMemoizer.StoreIfAbsentAsync(
                new RemoteAttemptStepKey
                {
                    Tenant = "tenant-memo",
                    EffectScope = zombieEffectScope,
                    StepKey = "zombie-write",
                },
                JsonSerializer.SerializeToElement(new { hacked = true }, WireOptions));
        }
        catch (BifrostLeaseLostException lost)
        {
            rejectedStatus = lost.StatusCode;
        }

        await Assert.That(rejectedStatus).IsEqualTo(HttpStatusCode.Conflict);

        var reqAttemptTwo = BuildExecutionRequest("tenant-memo", "order-scope-1", invocationId, workId, leaseAttemptTwo, effectGuid, "process-order", new OrderInput(40));
        var outcomeTwo = await executor.ExecuteCoreAsync(reqAttemptTwo, attemptNumber: 2, deploymentId: null, continuationContext: null);
        await Assert.That(outcomeTwo.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(substepOneRuns).IsEqualTo(1);
        await Assert.That(substepTwoRuns).IsEqualTo(1);
        await Assert.That(attemptTwoReplayedMemos).IsEqualTo(2);

        var finalOutput = (outcomeTwo.Result ?? throw new InvalidOperationException("Expected non-null value.")).Value.Deserialize<OrderOutput>(WireOptions) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(finalOutput.FinalTotal).IsEqualTo(((40 + 10) * 2) + 5);
    }

    [Test]
    public async Task ExternalEffectDisconnectBetweenAuthorizeAndObserveQuarantinesInReviewRequiredAndCleanObservationReplays()
    {
        string baseConn = ConnectionOrSkip();

        await using var db = await PrivateDatabase.CreateAsync(baseConn);

        int cleanChargeCalls = 0;
        await using var workerApp = await StartSdkWorkerAsync(
            configureOptions: opts => opts.DeploymentName = "payments-worker",
            configureHandlers: registry =>
            {
                registry.AddWorkflowEvaluator("payment-flow", 1, "payments.state", 1, (item, _) =>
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
                                NextNode = "charge",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "crash-after-authorize",
                                    JobVersion = 1,
                                    Request = new OrderInput(99),
                                    RequestSchemaId = "payments.charge",
                                    OperationKey = "op-crash-" + Guid.NewGuid().ToString("N"),
                                    DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
                                },
                            },
                        });
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                });

                registry.AddJobHandler<OrderInput, OrderOutput>(
                    "crash-after-authorize",
                    1,
                    async (ctx, input, ct) =>
                    {
                        return await ctx.ExecuteExternalEffectAsync<OrderOutput>(
                            "stripe:charge:disconnect",
                            "stripe.charges",
                            input,
                            _ => throw new InvalidOperationException("Simulated network drop before external acknowledgement"),
                            ct);
                    });

                registry.AddJobHandler<OrderInput, OrderOutput>(
                    "idempotent-observed-charge",
                    1,
                    async (ctx, input, ct) =>
                    {
                        return await ctx.ExecuteExternalEffectAsync(
                            "stripe:charge:clean",
                            "stripe.charges",
                            input,
                            _ =>
                            {
                                Interlocked.Increment(ref cleanChargeCalls);
                                return ValueTask.FromResult(new OrderOutput(input.Amount));
                            },
                            ct);
                    });
            },
            resolveLateServerUri: null);

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverApp.BaseUri;

        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterWorkflowRoute("payments-worker", new string('e', 64), "payment-flow", 1);

        using var client = CreateHttp2Client(serverApp.BaseUri, "tenant-effects");
        JsonElement initialPayload = JsonSerializer.SerializeToElement(new { amount = 99 }, WireOptions);
        var startResp = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "payment-flow",
                WorkflowVersion = 1,
                Scope = "pay-disconnect-1",
                DeploymentId = "payments-worker",
                InitialState = new StateEnvelopeV1
                {
                    SchemaId = "payments.state",
                    SchemaVersion = 1,
                    Digest = ServerStepStore.ComputePrefixedSha256(initialPayload),
                    Encoding = "inline",
                    MaxInlineBytes = 262_144,
                    Payload = initialPayload,
                },
            }));
        await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var settledResp = await client.GetAsync("/bifrost/v1/workflows/payment-flow/1:attach?scope=pay-disconnect-1");
        await Assert.That(settledResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var settled = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await settledResp.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);

        Guid cleanInv = Guid.CreateVersion7();
        Guid cleanWork = Guid.CreateVersion7();
        Guid cleanLease1 = Guid.CreateVersion7();
        Guid cleanLease2 = Guid.CreateVersion7();
        Guid cleanEffect = Guid.CreateVersion7();
        await SeedActiveAllocatorLeaseAsync(db.ConnectionString, "tenant-effects", "clean-scope", 1, cleanInv, cleanWork, cleanLease1);

        var executor = serverApp.App.Services.GetRequiredService<HttpStepExecutor>();
        var firstRun = await executor.ExecuteCoreAsync(
            BuildExecutionRequest("tenant-effects", "clean-scope", cleanInv, cleanWork, cleanLease1, cleanEffect, "idempotent-observed-charge", new OrderInput(250)),
            attemptNumber: 1,
            deploymentId: null,
            continuationContext: null);
        await Assert.That(firstRun.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(cleanChargeCalls).IsEqualTo(1);

        await RotateActiveAllocatorLeaseAsync(db.ConnectionString, "tenant-effects", cleanInv, cleanWork, cleanLease2);
        var replayRun = await executor.ExecuteCoreAsync(
            BuildExecutionRequest("tenant-effects", "clean-scope", cleanInv, cleanWork, cleanLease2, cleanEffect, "idempotent-observed-charge", new OrderInput(250)),
            attemptNumber: 2,
            deploymentId: null,
            continuationContext: null);
        await Assert.That(replayRun.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(cleanChargeCalls).IsEqualTo(1);
        await Assert.That(((replayRun.Result ?? throw new InvalidOperationException("Expected non-null value.")).Value.Deserialize<OrderOutput>(WireOptions) ?? throw new InvalidOperationException("Expected non-null value.")).FinalTotal).IsEqualTo(250);
    }

    [Test]
    public async Task DiscoveryExposesUpcastersAndBindingsEvaluateExecutesMultiHopStateUpcasterChain()
    {
        await using var workerApp = await StartSdkWorkerAsync(
            configureOptions: opts => opts.DeploymentName = "upcast-worker-v3",
            configureHandlers: registry =>
            {
                registry
                    .AddUpcaster(new OrderStateV1ToV2Upcaster())
                    .AddUpcaster(new OrderStateV2ToV3Upcaster())
                    .AddBindingDescriptor("orders.fairness", ["orders.input"], "bifrost.fairness_key", "/customerId")
                    .AddWorkflowEvaluator("order-lifecycle", 1, "orders.state", 3, (item, _) =>
                        ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 1,
                                NextState = item.CurrentState ?? throw new InvalidOperationException("Expected current state."),
                                NextNode = item.CurrentNode,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        }));
            },
            resolveLateServerUri: null);

        using var client = CreateHttp2Client(workerApp.BaseUri);
        var discResp = await client.GetAsync("/bifrost/v1/discovery");
        await Assert.That(discResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var manifest = (await JsonSerializer.DeserializeAsync<HandlerDiscoveryManifestV1>(
            await discResp.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(manifest.DeploymentName).IsEqualTo("upcast-worker-v3");
        await Assert.That(manifest.Upcasters.Count).IsEqualTo(2);
        await Assert.That(manifest.Bindings.Count).IsEqualTo(1);
        await Assert.That(manifest.Bindings[0].JsonPointer).IsEqualTo("/customerId");

        JsonElement v1Payload = JsonSerializer.SerializeToElement(new { amountCents = 1500 }, WireOptions);
        var evalResp = await client.PostAsync(
            "/bifrost/v1/bindings:evaluate",
            JsonContent(new BindingEvaluateBatchRequestV1
            {
                ProtocolVersion = "1.0",
                DeploymentId = "upcast-worker-v3",
                GraphDigest = new string('f', 64),
                Items =
                [
                    new BindingEvaluateItemV1
                    {
                        ItemId = "upcast-1",
                        EvaluateKind = BindingEvaluateKindV1.UpcastAndPrepare,
                        WorkflowName = "order-lifecycle",
                        WorkflowVersion = 1,
                        CurrentNode = "await-ship",
                        ExpectedRunRevision = 4,
                        CurrentState = new StateEnvelopeV1
                        {
                            SchemaId = "orders.state",
                            SchemaVersion = 1,
                            Digest = ServerStepStore.ComputePrefixedSha256(v1Payload),
                            Encoding = "inline",
                            MaxInlineBytes = 262_144,
                            Payload = v1Payload,
                        },
                        Arguments = [],
                        EvaluatedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                    },
                ],
            }));
        await Assert.That(evalResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var batchResult = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchResponseV1>(
            await evalResp.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(batchResult.Results.Count).IsEqualTo(1);
        await Assert.That(batchResult.Results[0].Succeeded).IsTrue();

        var nextState = TestValue.Required(batchResult.Results[0].Continuation).NextState;
        await Assert.That(nextState.SchemaVersion).IsEqualTo(3);
        JsonElement upgraded = nextState.Payload is JsonElement elem
            ? elem
            : JsonSerializer.SerializeToElement(nextState.Payload, WireOptions);
        await Assert.That(upgraded.GetProperty("currency").GetString()).IsEqualTo("USD");
        await Assert.That(upgraded.GetProperty("taxVerified").GetBoolean()).IsTrue();
        await Assert.That(upgraded.GetProperty("amountCents").GetInt32()).IsEqualTo(1500);
    }

    [Test]
    public async Task FragmentedAndBomPrefixedRequestsSucceedAcrossSynchronousHeartbeatAndEmptyUpcasterPaths()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = timeout.Token;
        DateTimeOffset expectedDeadline = new(2026, 12, 13, 6, 30, 0, TimeSpan.Zero);
        DateTimeOffset observedDeadline = default;
        string padding = new('p', 9000);
        var releaseAsyncHeartbeat = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseStrictHeartbeat = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var worker = await StartSdkWorkerAsync(
            configureOptions: opts =>
            {
                opts.DeploymentName = "sdk-hotpath-worker";
                opts.HeartbeatInterval = TimeSpan.FromMilliseconds(15);
                opts.AllowUnacknowledgedStreamMemos = true;
            },
            configureHandlers: registry =>
            {
                registry
                    .AddJobHandler<PaddedOrderInput, OrderOutput>(
                        "sync-job",
                        1,
                        (ctx, input, _) =>
                        {
                            observedDeadline = ctx.DeadlineUtc;
                            return ValueTask.FromResult(new OrderOutput(input.Amount + input.Note.Length));
                        })
                    .AddStepContinuationEvaluator(
                        "sync-job",
                        1,
                        (_, contCtx, output, _) =>
                        {
                            var statePayload = JsonSerializer.SerializeToElement(
                                new { total = output.GetProperty("FinalTotal").GetInt32() },
                                WireOptions);
                            return ValueTask.FromResult<SpeculativeContinuationV1?>(new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = contCtx.ExpectedRunRevision,
                                NextState = new StateEnvelopeV1
                                {
                                    SchemaId = "orders.state",
                                    SchemaVersion = 1,
                                    Digest = ServerStepStore.ComputePrefixedSha256(statePayload),
                                    Encoding = "inline",
                                    MaxInlineBytes = 262_144,
                                    Payload = statePayload,
                                },
                                NextNode = null,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            });
                        })
                    .AddJobHandler<OrderInput, OrderOutput>(
                        "async-heartbeat-job",
                        1,
                        async (ctx, input, jobCt) =>
                        {
                            int memoVal = await ctx.RunAsync(
                                "hb-memo",
                                _ => ValueTask.FromResult(input.Amount * 3),
                                cancellationToken: jobCt);
                            await releaseAsyncHeartbeat.Task.WaitAsync(jobCt);
                            return new OrderOutput(memoVal + 1);
                        })
                    .AddWorkflowEvaluator(
                        "plain-flow",
                        1,
                        "plain.state",
                        1,
                        (item, _) => ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 0,
                                NextState = item.CurrentState ?? throw new InvalidOperationException("Expected non-null value."),
                                NextNode = "done",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        }));
            },
            resolveLateServerUri: null);

        using var client = CreateHttp2Client(worker.BaseUri);
        var stateJson = JsonSerializer.SerializeToElement(new { seed = 7 }, WireOptions);
        var stepRequest = new StepExecuteRequestV1
        {
            ProtocolVersion = "1.0",
            Tenant = "tenant-sdk-fast",
            InvocationId = Guid.CreateVersion7().ToString("N"),
            WorkId = Guid.CreateVersion7().ToString("D"),
            EffectScope = Guid.CreateVersion7().ToString("N"),
            LeaseToken = "token-sync-1",
            Generation = 1,
            Attempt = 1,
            JobName = "sync-job",
            JobVersion = 1,
            OperationKey = "op-sync-1",
            DeadlineUtc = expectedDeadline.ToString("O", CultureInfo.InvariantCulture),
            Input = JsonSerializer.SerializeToElement(new PaddedOrderInput(25, padding), WireOptions),
            ContinuationContext = new StepContinuationContextV1
            {
                WorkflowName = "plain-flow",
                WorkflowVersion = 1,
                Scope = "scope-1",
                DeploymentId = "sdk-hotpath-worker",
                GraphDigest = new string('b', 64),
                CurrentNode = "step-1",
                ExpectedRunRevision = 1,
                CurrentState = new StateEnvelopeV1
                {
                    SchemaId = "orders.state",
                    SchemaVersion = 1,
                    Digest = ServerStepStore.ComputePrefixedSha256(stateJson),
                    Encoding = "inline",
                    MaxInlineBytes = 262_144,
                    Payload = stateJson,
                },
                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
            },
        };

        using (var syncResp = await client.PostAsync("/bifrost/v1/steps:execute", JsonContent(stepRequest), ct))
        {
            await Assert.That(syncResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            string rawLines = await syncResp.Content.ReadAsStringAsync(ct);
            var completed = (StepCompletedFrameV1)(JsonSerializer.Deserialize<StepStreamFrameV1>(rawLines.Trim(), WireOptions) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(completed.Outcome).IsEqualTo(StepAttemptOutcomeKindV1.Succeeded);
            await Assert.That(completed.SpeculativeContinuation).IsNotNull();
            await Assert.That(observedDeadline).IsEqualTo(expectedDeadline);
        }

        byte[] stepBytes = JsonSerializer.SerializeToUtf8Bytes(stepRequest, WireOptions);
        using (var bomFragmentedResp = await client.PostAsync(
            "/bifrost/v1/steps:execute",
            new FragmentedStreamContent(stepBytes, prependUtf8Bom: true, chunkSize: 127),
            ct))
        {
            await Assert.That(bomFragmentedResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            string rawLines = await bomFragmentedResp.Content.ReadAsStringAsync(ct);
            var completed = (StepCompletedFrameV1)TestValue.Required(JsonSerializer.Deserialize<StepStreamFrameV1>(rawLines.Trim(), WireOptions));
            await Assert.That(completed.Outcome).IsEqualTo(StepAttemptOutcomeKindV1.Succeeded);
            JsonElement resEl = (JsonElement)(completed.Result ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(resEl.GetProperty("FinalTotal").GetInt32()).IsEqualTo(25 + padding.Length);
        }

        var asyncStepReq = stepRequest with
        {
            JobName = "async-heartbeat-job",
            Input = JsonSerializer.SerializeToElement(new OrderInput(14), WireOptions),
            ContinuationContext = null,
        };
        var frames = await ReadStreamingStepFramesAsync(
            client,
            asyncStepReq,
            releaseWhen: seen =>
                seen.OfType<StepMemoFrameV1>().Any() &&
                seen.OfType<StepHeartbeatFrameV1>().Any(hb => hb.ProgressDetail == "alive"),
            releaseAsyncHeartbeat,
            ct);
        var observedMemos = frames.OfType<StepMemoFrameV1>().ToArray();
        await Assert.That(observedMemos.Length).IsEqualTo(1);
        await Assert.That(observedMemos[0].StepKey).IsEqualTo("hb-memo");
        var observedHeartbeats = frames.OfType<StepHeartbeatFrameV1>().ToArray();
        await Assert.That(observedHeartbeats.Length).IsGreaterThanOrEqualTo(1);
        await Assert.That(observedHeartbeats.Any(hb => hb.ProgressDetail == "alive")).IsTrue();
        var asyncCompleted = frames.OfType<StepCompletedFrameV1>().Single();
        await Assert.That(((JsonElement)TestValue.Required(asyncCompleted.Result)).GetProperty("FinalTotal").GetInt32()).IsEqualTo(43);

        var batchReq = new BindingEvaluateBatchRequestV1
        {
            ProtocolVersion = "1.0",
            DeploymentId = "sdk-hotpath-worker",
            GraphDigest = new string('c', 64),
            Items =
            [
                new BindingEvaluateItemV1
                {
                    ItemId = "plain-upcast-noop",
                    EvaluateKind = BindingEvaluateKindV1.UpcastAndPrepare,
                    WorkflowName = "plain-flow",
                    WorkflowVersion = 1,
                    CurrentNode = "start",
                    ExpectedRunRevision = 0,
                    CurrentState = new StateEnvelopeV1
                    {
                        SchemaId = "plain.state",
                        SchemaVersion = 1,
                        Digest = ServerStepStore.ComputePrefixedSha256(stateJson),
                        Encoding = "inline",
                        MaxInlineBytes = 262_144,
                        Payload = stateJson,
                    },
                    Arguments = [],
                    EvaluatedAtUtc = DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                },
            ],
        };
        byte[] batchBytes = JsonSerializer.SerializeToUtf8Bytes(batchReq, WireOptions);
        using var evalResp = await client.PostAsync(
            "/bifrost/v1/bindings:evaluate",
            new FragmentedStreamContent(batchBytes, prependUtf8Bom: true, chunkSize: 61),
            ct);
        await Assert.That(evalResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var evalBody = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchResponseV1>(
            await evalResp.Content.ReadAsStreamAsync(ct),
            WireOptions,
            ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(evalBody.Results.Count).IsEqualTo(1);
        await Assert.That(evalBody.Results[0].Succeeded).IsTrue();
        await Assert.That(TestValue.Required(evalBody.Results[0].Continuation).NextNode).IsEqualTo("done");

        await using var defaultMemoDisabledWorker = await StartSdkWorkerAsync(
            configureOptions: opts =>
            {
                opts.DeploymentName = "sdk-default-strict-worker";
                opts.HeartbeatInterval = TimeSpan.FromMilliseconds(15);
                opts.AllowUnacknowledgedStreamMemos = false;
            },
            configureHandlers: registry =>
            {
                registry
                    .AddJobHandler<OrderInput, OrderOutput>(
                        "strict-sync-job",
                        1,
                        (_, input, _) => ValueTask.FromResult(new OrderOutput(input.Amount + 100)))
                    .AddJobHandler<OrderInput, OrderOutput>(
                        "strict-concurrent-hb-job",
                        1,
                        async (ctx, input, jobCt) =>
                        {
                            await Task.WhenAll(
                                ctx.HeartbeatAsync("hb-a", jobCt).AsTask(),
                                ctx.HeartbeatAsync("hb-b", jobCt).AsTask());
                            await releaseStrictHeartbeat.Task.WaitAsync(jobCt);
                            return new OrderOutput(input.Amount + 200);
                        });
            },
            resolveLateServerUri: null);

        using var strictClient = CreateHttp2Client(defaultMemoDisabledWorker.BaseUri);
        var strictSyncReq = stepRequest with
        {
            JobName = "strict-sync-job",
            Input = JsonSerializer.SerializeToElement(new OrderInput(5), WireOptions),
            ContinuationContext = null,
        };
        using (var strictSyncResp = await strictClient.PostAsync("/bifrost/v1/steps:execute", JsonContent(strictSyncReq), ct))
        {
            await Assert.That(strictSyncResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            var frame = (StepCompletedFrameV1)(JsonSerializer.Deserialize<StepStreamFrameV1>(
                (await strictSyncResp.Content.ReadAsStringAsync(ct)).Trim(),
                WireOptions) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(((JsonElement)TestValue.Required(frame.Result)).GetProperty("FinalTotal").GetInt32()).IsEqualTo(105);
        }

        var strictHbReq = strictSyncReq with { JobName = "strict-concurrent-hb-job" };
        var hbFrames = await ReadStreamingStepFramesAsync(
            strictClient,
            strictHbReq,
            releaseWhen: seen =>
                seen.OfType<StepHeartbeatFrameV1>().Any(hb => hb.ProgressDetail == "hb-a") &&
                seen.OfType<StepHeartbeatFrameV1>().Any(hb => hb.ProgressDetail == "hb-b") &&
                seen.OfType<StepHeartbeatFrameV1>().Any(hb => hb.ProgressDetail == "alive"),
            releaseStrictHeartbeat,
            ct);
        var strictHeartbeats = hbFrames.OfType<StepHeartbeatFrameV1>().ToArray();
        await Assert.That(strictHeartbeats.Length).IsGreaterThanOrEqualTo(3);
        await Assert.That(strictHeartbeats.Any(hb => hb.ProgressDetail == "hb-a")).IsTrue();
        await Assert.That(strictHeartbeats.Any(hb => hb.ProgressDetail == "hb-b")).IsTrue();
        await Assert.That(strictHeartbeats.Any(hb => hb.ProgressDetail == "alive")).IsTrue();
        var done = hbFrames.OfType<StepCompletedFrameV1>().Single();
        await Assert.That(((JsonElement)TestValue.Required(done.Result)).GetProperty("FinalTotal").GetInt32()).IsEqualTo(205);
    }

    private static async Task<IReadOnlyList<StepStreamFrameV1>> ReadStreamingStepFramesAsync(
        HttpClient client,
        StepExecuteRequestV1 request,
        Func<IReadOnlyList<StepStreamFrameV1>, bool> releaseWhen,
        TaskCompletionSource<bool> releaseSignal,
        CancellationToken cancellationToken)
    {
        var frames = new List<StepStreamFrameV1>();
        try
        {
            using var httpReq = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/steps:execute")
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                Content = JsonContent(request),
            };
            using var resp = await client.SendAsync(httpReq, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
            await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            await using var stream = await resp.Content.ReadAsStreamAsync(cancellationToken);
            using var reader = new StreamReader(stream, Encoding.UTF8);
            while (await reader.ReadLineAsync(cancellationToken) is { } line)
            {
                if (string.IsNullOrWhiteSpace(line))
                {
                    continue;
                }

                frames.Add(JsonSerializer.Deserialize<StepStreamFrameV1>(line, WireOptions) ?? throw new InvalidOperationException("Expected non-null value."));
                if (!releaseWhen(frames))
                {
                    continue;
                }

                releaseSignal.TrySetResult(true);
            }
        }
        finally
        {
            releaseSignal.TrySetResult(true);
        }

        return frames;
    }

    private static string ConnectionOrSkip()
    {
        var connection = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(connection), "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        return TestValue.Required(connection);
    }

    private static StepExecutionRequest BuildExecutionRequest(
        string tenant,
        string scope,
        Guid invocationId,
        Guid workId,
        Guid leaseId,
        Guid effectId,
        string jobName,
        OrderInput input)
    {
        string digest = new('a', 64);
        return new StepExecutionRequest
        {
            Address = new DispatchAddress(tenant, scope, 1, invocationId),
            WorkId = workId,
            LeaseId = leaseId,
            AttemptId = Guid.CreateVersion7(),
            EffectId = effectId,
            ActivationId = "sdk-test-dep",
            GraphDigest = digest,
            Executable = new ActivatedJobExecutable(new VersionedKey(jobName, 1), jobName, digest, digest, digest, digest),
            OperationKey = "op-" + invocationId.ToString("N"),
            InputSchema = "orders.input",
            InputUtf8 = JsonSerializer.SerializeToUtf8Bytes(input, WireOptions),
            ResultSchema = "orders.output",
            ExecutionDeadline = DateTimeOffset.UtcNow.AddMinutes(5),
        };
    }

    private static async Task SeedActiveAllocatorLeaseAsync(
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

    [Test]
    public async Task DiscoveryAdvertisesFusedStepSessionCapabilityAndWorkflowStartsUnlessHmacSigningOrDisabled()
    {
        await using var defaultWorker = await StartSdkWorkerAsync(
            configureOptions: opts => opts.DeploymentName = "sdk-cap-default",
            configureHandlers: registry =>
            {
                registry
                    .AddPortableServiceJson("""{"format":1,"service":"orders","version":1}""")
                    .AddWorkflowStartDescriptor(new HandlerWorkflowStartDescriptorV1
                    {
                        WorkflowName = "checkout",
                        WorkflowVersion = 1,
                        StateSchemaId = "orders.state",
                        StateSchemaVersion = 1,
                        EntryNode = "charge",
                        JobName = "charge-card",
                        JobVersion = 1,
                        RequestSchemaId = "orders.charge",
                        OperationKey = "op-charge",
                        InputJsonPointer = "/payment",
                    });
            },
            resolveLateServerUri: null);

        using var defaultClient = CreateHttp2Client(defaultWorker.BaseUri);
        using var resp = await defaultClient.GetAsync("/bifrost/v1/discovery");
        await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var manifest = JsonSerializer.Deserialize<HandlerDiscoveryManifestV1>(await resp.Content.ReadAsStringAsync(), WireOptions);
        await Assert.That(manifest).IsNotNull();
        await Assert.That(manifest!.Capabilities).IsNotNull();
        await Assert.That(manifest.Capabilities!).Contains("fused-step-session.v1");
        await Assert.That(manifest.Capabilities!).Contains("reusable-step-session.v1");
        await Assert.That(manifest.WorkflowStarts).IsNotNull();
        await Assert.That(manifest.WorkflowStarts![0].InputJsonPointer).IsEqualTo("/payment");

        byte[] signingKey = System.Security.Cryptography.RandomNumberGenerator.GetBytes(32);
        await using var signedWorker = await StartSdkWorkerAsync(
            configureOptions: opts =>
            {
                opts.DeploymentName = "sdk-cap-signed";
                opts.TransportSigningKey = signingKey;
            },
            configureHandlers: registry => registry.AddPortableServiceJson("""{"format":1,"service":"orders","version":1}"""),
            resolveLateServerUri: null);

        using var unsignedClient = CreateHttp2Client(signedWorker.BaseUri);
        using var unsignedSessionResp = await unsignedClient.PostAsync("/bifrost/v1/steps:session", JsonContent(new { }));
        await Assert.That(unsignedSessionResp.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);

        using var signedHandler = new BifrostTransportSigningHandler(
            new SocketsHttpHandler { AllowAutoRedirect = false, EnableMultipleHttp2Connections = true },
            signingKey);
        using var signedClient = new HttpClient(signedHandler, disposeHandler: true)
        {
            BaseAddress = signedWorker.BaseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        using var signedDiscoveryResp = await signedClient.GetAsync("/bifrost/v1/discovery");
        await Assert.That(signedDiscoveryResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var signedManifest = JsonSerializer.Deserialize<HandlerDiscoveryManifestV1>(await signedDiscoveryResp.Content.ReadAsStringAsync(), WireOptions);
        await Assert.That(signedManifest).IsNotNull();
        await Assert.That(signedManifest!.Capabilities).IsNotNull();
        await Assert.That(signedManifest.Capabilities!).Contains("fused-step-session.v1");
    }

    private static StepExecuteRequestV1 StandaloneSessionCommand(string deadlineUtc) =>
        new()
        {
            ProtocolVersion = "1.0",
            Tenant = "t1",
            InvocationId = Guid.CreateVersion7().ToString("N"),
            WorkId = Guid.CreateVersion7().ToString("D"),
            EffectScope = Guid.CreateVersion7().ToString("N"),
            LeaseToken = "tok-1",
            Generation = 1,
            Attempt = 1,
            JobName = "standalone-echo",
            JobVersion = 1,
            OperationKey = "op-job-1",
            DeadlineUtc = deadlineUtc,
            Input = JsonSerializer.SerializeToElement(new OrderInput(10), WireOptions),
        };

    [Test]
    public async Task ReusableStepSessionReportsJsonExceptionForMalformedFollowUpCommand()
    {
        await using var worker = await StartSdkWorkerAsync(
            opts => opts.DeploymentName = "sdk-malformed-session",
            registry => registry.AddJobHandler<OrderInput, OrderOutput>(
                "standalone-echo", 1, (_, input, _) => ValueTask.FromResult(new OrderOutput(input.Amount * 2))),
            resolveLateServerUri: null);
        using var client = CreateHttp2Client(worker.BaseUri);
        var first = StandaloneSessionCommand(DateTimeOffset.UtcNow.AddMinutes(1).ToString("O", CultureInfo.InvariantCulture));
        using var commands = new StringContent(JsonSerializer.Serialize(first, WireOptions) + "\n{!\n", Encoding.UTF8, "application/x-ndjson");
        using var response = await client.PostAsync("/bifrost/v1/steps:session", commands);
        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var lines = (await response.Content.ReadAsStringAsync()).Split('\n', StringSplitOptions.RemoveEmptyEntries);
        await Assert.That(lines.Length).IsEqualTo(2);
        await Assert.That(Completion(lines[0]).Outcome).IsEqualTo(StepAttemptOutcomeKindV1.Succeeded);
        var failed = Completion(lines[1]);
        await Assert.That(failed.Outcome).IsEqualTo(StepAttemptOutcomeKindV1.Failed);
        await Assert.That(failed.FailureCode).IsEqualTo(nameof(JsonException));
        await Assert.That(TestValue.Required(failed.Retryable)).IsFalse();

        static StepCompletedFrameV1 Completion(string line) =>
            (StepCompletedFrameV1)TestValue.Required(JsonSerializer.Deserialize<StepStreamFrameV1>(line, WireOptions));
    }

    [Test]
    public async Task ReusableStepSessionProcessesMultipleStandaloneAndFusedInvocationsOnOneDuplexStream()
    {
        string deadlineUtc = DateTimeOffset.UtcNow.AddMinutes(10).ToString("O", CultureInfo.InvariantCulture);
        await using var worker = await StartSdkWorkerAsync(
            configureOptions: opts => opts.DeploymentName = "sdk-reusable-session",
            configureHandlers: registry =>
            {
                registry
                    .AddJobHandler<OrderInput, OrderOutput>(
                        "standalone-echo",
                        1,
                        (_, input, _) => ValueTask.FromResult(new OrderOutput(input.Amount * 2)))
                    .AddJobHandler<OrderInput, OrderOutput>(
                        "wf-step",
                        1,
                        (ctx, input, _) =>
                        {
                            if (ctx.ContinuationContext is { CurrentNode: "step1" } cont)
                            {
                                JsonElement nextStatePayload = JsonSerializer.SerializeToElement(new { amountCents = input.Amount + 5 }, WireOptions);
                                ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = cont.ExpectedRunRevision,
                                    NextState = new StateEnvelopeV1
                                    {
                                        SchemaId = "orders.state",
                                        SchemaVersion = 1,
                                        Digest = "sha256:0000000000000000000000000000000000000000000000000000000000000000",
                                        Encoding = "inline",
                                        MaxInlineBytes = 262_144,
                                        Payload = nextStatePayload,
                                    },
                                    NextNode = "step2",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = new StagedDispatchIntentV1
                                    {
                                        JobName = "wf-step",
                                        JobVersion = 1,
                                        Request = JsonSerializer.SerializeToElement(new OrderInput(input.Amount + 5), WireOptions),
                                        RequestSchemaId = "orders.input",
                                        OperationKey = "op-wf-2",
                                        DeadlineUtc = deadlineUtc,
                                    },
                                });
                            }

                            return ValueTask.FromResult(new OrderOutput(input.Amount + 1));
                        });
            },
            resolveLateServerUri: null);

        using var client = CreateHttp2Client(worker.BaseUri);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var pipe = new System.IO.Pipelines.Pipe();
        using var req = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/steps:session")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = new PipeDuplexTestContent(pipe.Reader, deadline.Token),
        };

        async Task WriteCommandLineAsync<T>(T cmd)
        {
            byte[] line = JsonSerializer.SerializeToUtf8Bytes(cmd, WireOptions);
            await pipe.Writer.WriteAsync(line, deadline.Token);
            await pipe.Writer.WriteAsync("\n"u8.ToArray(), deadline.Token);
            await pipe.Writer.FlushAsync(deadline.Token);
        }

        await WriteCommandLineAsync(StandaloneSessionCommand(deadlineUtc));

        try
        {
            using var resp = await client.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, deadline.Token);
            await Assert.That(resp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            await using var respStream = await resp.Content.ReadAsStreamAsync(deadline.Token);
            using var reader = new StreamReader(respStream);

            string? line1 = await reader.ReadLineAsync(deadline.Token);
            await Assert.That(line1).IsNotNull();
            var frame1 = (StepCompletedFrameV1)(JsonSerializer.Deserialize<StepStreamFrameV1>(line1!, WireOptions) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(frame1.Outcome).IsEqualTo(StepAttemptOutcomeKindV1.Succeeded);
            await Assert.That((JsonSerializer.Deserialize<OrderOutput>((JsonElement)(frame1.Result ?? throw new InvalidOperationException("Expected non-null value.")), WireOptions) ?? throw new InvalidOperationException("Expected non-null value.")).FinalTotal).IsEqualTo(20);

            await WriteCommandLineAsync(new StepExecuteRequestV1
            {
                ProtocolVersion = "1.0",
                Tenant = "t1",
                InvocationId = Guid.CreateVersion7().ToString("N"),
                WorkId = Guid.CreateVersion7().ToString("D"),
                EffectScope = Guid.CreateVersion7().ToString("N"),
                LeaseToken = "tok-wf-1",
                Generation = 1,
                Attempt = 1,
                JobName = "wf-step",
                JobVersion = 1,
                OperationKey = "op-wf-1",
                DeadlineUtc = deadlineUtc,
                Input = JsonSerializer.SerializeToElement(new OrderInput(100), WireOptions),
                ContinuationContext = new StepContinuationContextV1
                {
                    WorkflowName = "checkout",
                    WorkflowVersion = 1,
                    Scope = "order-1",
                    DeploymentId = "dep-1",
                    GraphDigest = "0000000000000000000000000000000000000000000000000000000000000000",
                    CurrentNode = "step1",
                    ExpectedRunRevision = 1,
                    CurrentState = new StateEnvelopeV1
                    {
                        SchemaId = "orders.state",
                        SchemaVersion = 1,
                        Digest = "sha256:0000000000000000000000000000000000000000000000000000000000000000",
                        Encoding = "inline",
                        MaxInlineBytes = 262_144,
                        Payload = JsonSerializer.SerializeToElement(new { amountCents = 100 }, WireOptions),
                    },
                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                },
            });

            string? line2 = await reader.ReadLineAsync(deadline.Token);
            await Assert.That(line2).IsNotNull();
            var frame2 = (StepCompletedFrameV1)(JsonSerializer.Deserialize<StepStreamFrameV1>(line2!, WireOptions) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(frame2.Outcome).IsEqualTo(StepAttemptOutcomeKindV1.Succeeded);
            var output2 = JsonSerializer.Deserialize<OrderOutput>((JsonElement)TestValue.Required(frame2.Result), WireOptions);
            await Assert.That(TestValue.Required(output2).FinalTotal).IsEqualTo(101);

            await WriteCommandLineAsync(new StepSessionContinueV1
            {
                ProtocolVersion = "1.0",
                Kind = "continue",
                InvocationId = Guid.CreateVersion7().ToString("N"),
                WorkId = Guid.CreateVersion7().ToString("D"),
                EffectScope = Guid.CreateVersion7().ToString("N"),
                LeaseToken = "tok-wf-2",
                Generation = 1,
                Attempt = 1,
                JobName = "wf-step",
                JobVersion = 1,
                OperationKey = "op-wf-2",
                DeadlineUtc = deadlineUtc,
                CurrentNode = "step2",
                ExpectedRunRevision = 2,
            });

            string? line3 = await reader.ReadLineAsync(deadline.Token);
            await Assert.That(line3).IsNotNull();
            var frame3 = (StepCompletedFrameV1)(JsonSerializer.Deserialize<StepStreamFrameV1>(line3!, WireOptions) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(frame3.Outcome).IsEqualTo(StepAttemptOutcomeKindV1.Succeeded);
            var output3 = JsonSerializer.Deserialize<OrderOutput>((JsonElement)TestValue.Required(frame3.Result), WireOptions);
            await Assert.That(TestValue.Required(output3).FinalTotal).IsEqualTo(106);

            await WriteCommandLineAsync(new StepExecuteRequestV1
            {
                ProtocolVersion = "1.0",
                Tenant = "t1",
                InvocationId = Guid.CreateVersion7().ToString("N"),
                WorkId = Guid.CreateVersion7().ToString("D"),
                EffectScope = Guid.CreateVersion7().ToString("N"),
                LeaseToken = "tok-2",
                Generation = 1,
                Attempt = 1,
                JobName = "standalone-echo",
                JobVersion = 1,
                OperationKey = "op-job-2",
                DeadlineUtc = deadlineUtc,
                Input = JsonSerializer.SerializeToElement(new OrderInput(21), WireOptions),
            });

            string? line4 = await reader.ReadLineAsync(deadline.Token);
            await Assert.That(line4).IsNotNull();
            var frame4 = (StepCompletedFrameV1)(JsonSerializer.Deserialize<StepStreamFrameV1>(line4!, WireOptions) ?? throw new InvalidOperationException("Expected non-null value."));
            await Assert.That(frame4.Outcome).IsEqualTo(StepAttemptOutcomeKindV1.Succeeded);
            var output4 = JsonSerializer.Deserialize<OrderOutput>((JsonElement)TestValue.Required(frame4.Result), WireOptions);
            await Assert.That(TestValue.Required(output4).FinalTotal).IsEqualTo(42);

            await pipe.Writer.CompleteAsync();
            string? eofLine = await reader.ReadLineAsync(deadline.Token);
            await Assert.That(eofLine).IsNull();
        }
        finally
        {
            await pipe.Writer.CompleteAsync();
        }
    }

    private sealed class PipeDuplexTestContent(System.IO.Pipelines.PipeReader reader, CancellationToken token) : HttpContent
    {
        protected override bool TryComputeLength(out long length)
        {
            length = -1;
            return false;
        }

        protected override async Task SerializeToStreamAsync(Stream stream, TransportContext? context)
        {
            try
            {
                while (true)
                {
                    var read = await reader.ReadAsync(token);
                    await ProcessBufferAsync(stream, read, token);

                    await stream.FlushAsync(token);
                    reader.AdvanceTo(read.Buffer.End);
                    if (read.IsCompleted)
                    {
                        break;
                    }
                }
            }
            finally
            {
                await reader.CompleteAsync();
            }

            static async ValueTask ProcessBufferAsync(Stream stream, System.IO.Pipelines.ReadResult read, CancellationToken token)
            {
                foreach (var seg in read.Buffer)
                {
                    await stream.WriteAsync(seg, token);
                }
            }
        }
    }

    private static async Task RotateActiveAllocatorLeaseAsync(
        string connectionString,
        string tenant,
        Guid invocationId,
        Guid workId,
        Guid newLeaseId)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.intent
            SET lease_id = $4,
                lease_expires_at = clock_timestamp() + interval '5 minutes'
            WHERE tenant = $1 AND invocation_id = $2 AND work_id = $3
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Uuid(invocationId)
            .Uuid(workId)
            .Uuid(newLeaseId);
        await cmd.ExecuteNonQueryAsync();
    }

    private static ByteArrayContent JsonContent<T>(T value)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(value, WireOptions);
        var content = new ByteArrayContent(bytes);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return content;
    }

    private static HttpClient CreateHttp2Client(Uri baseUri, string? tenant = null)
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
        if (tenant is not null)
        {
            client.DefaultRequestHeaders.Add("X-Bifrost-Tenant", tenant);
        }

        return client;
    }

    private static async Task<RunningApp> StartSdkWorkerAsync(
        Action<BifrostHandlerSdkOptions> configureOptions,
        Action<BifrostHandlerRegistry> configureHandlers,
        Func<Uri?>? resolveLateServerUri)
    {
        _ = resolveLateServerUri;
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen =>
            {
                listen.Protocols = HttpProtocols.Http2;
            });
        });

        builder.Services.AddBifrostHandlerSdk(configureOptions, configureHandlers);
        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<RunningApp> StartServerHostAsync(string connectionString, Uri workerBaseUri)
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
            opts.DefaultPoolCapacity = 32;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });

        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private sealed record OrderInput(int Amount);

    private sealed record PaddedOrderInput(int Amount, string Note);

    private sealed record OrderOutput(int FinalTotal);

    private sealed class FragmentedStreamContent : HttpContent
    {
        private readonly byte[] payload;
        private readonly bool prependUtf8Bom;
        private readonly int chunkSize;

        public FragmentedStreamContent(byte[] payload, bool prependUtf8Bom, int chunkSize)
        {
            this.payload = payload;
            this.prependUtf8Bom = prependUtf8Bom;
            this.chunkSize = chunkSize;
            this.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        }

        protected override async Task SerializeToStreamAsync(Stream stream, TransportContext? context)
        {
            if (this.prependUtf8Bom)
            {
                await stream.WriteAsync(new byte[] { 0xEF, 0xBB, 0xBF });
                await stream.FlushAsync();
                await Task.Yield();
            }

            for (int offset = 0; offset < this.payload.Length; offset += this.chunkSize)
            {
                int count = Math.Min(this.chunkSize, this.payload.Length - offset);
                await stream.WriteAsync(this.payload.AsMemory(offset, count));
                await stream.FlushAsync();
                await Task.Yield();
            }
        }

        protected override bool TryComputeLength(out long length)
        {
            length = 0;
            return false;
        }
    }

    private sealed class OrderStateV1ToV2Upcaster : IWorkflowStateUpcaster
    {
        public string SchemaId => "orders.state";

        public int FromVersion => 1;

        public int ToVersion => 2;

        public JsonElement Upcast(JsonElement priorState) =>
            JsonSerializer.SerializeToElement(
                new
                {
                    amountCents = priorState.GetProperty("amountCents").GetInt32(),
                    currency = "USD",
                },
                WireOptions);
    }

    private sealed class OrderStateV2ToV3Upcaster : IWorkflowStateUpcaster
    {
        public string SchemaId => "orders.state";

        public int FromVersion => 2;

        public int ToVersion => 3;

        public JsonElement Upcast(JsonElement priorState) =>
            JsonSerializer.SerializeToElement(
                new
                {
                    amountCents = priorState.GetProperty("amountCents").GetInt32(),
                    currency = priorState.GetProperty("currency").GetString(),
                    taxVerified = true,
                },
                WireOptions);
    }

    private sealed record RunningApp(WebApplication App, Uri BaseUri) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(this.App);
            await this.App.DisposeAsync();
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
            string dbName = $"bifrost_sdk_{Guid.NewGuid():N}";
            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConnectionString))
            {
                var conn = connScope.Connection;
                await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), conn);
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
            WorkflowConnectionScope.ClearPool(this.ConnectionString);

            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.dbName)} WITH (FORCE)", conn);
            await cmd.ExecuteNonQueryAsync();
        }
    }
}
