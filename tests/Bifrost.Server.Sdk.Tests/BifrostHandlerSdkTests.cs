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
using Bifrost.Services;
using Bifrost.Services.Compilation;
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
    public async Task MidStreamKillReplaysAttemptOneMemosWithZeroExtraReadsAndRejectsZombieAttemptOneMemoWrite()
    {
        if (GetBaseConnectionString() is not { } baseConn)
        {
            return;
        }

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

        var finalOutput = outcomeTwo.Result!.Value.Deserialize<OrderOutput>(WireOptions)!;
        await Assert.That(finalOutput.FinalTotal).IsEqualTo(((40 + 10) * 2) + 5);
    }

    [Test]
    public async Task ExternalEffectDisconnectBetweenAuthorizeAndObserveQuarantinesInReviewRequiredAndCleanObservationReplays()
    {
        if (GetBaseConnectionString() is not { } baseConn)
        {
            return;
        }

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
                                NextState = item.CurrentState!,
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
            WireOptions))!;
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
        await Assert.That(replayRun.Result!.Value.Deserialize<OrderOutput>(WireOptions)!.FinalTotal).IsEqualTo(250);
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
                                NextState = item.CurrentState!,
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
            WireOptions))!;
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
            WireOptions))!;
        await Assert.That(batchResult.Results.Count).IsEqualTo(1);
        await Assert.That(batchResult.Results[0].Succeeded).IsTrue();

        var nextState = batchResult.Results[0].Continuation!.NextState;
        await Assert.That(nextState.SchemaVersion).IsEqualTo(3);
        JsonElement upgraded = nextState.Payload is JsonElement elem
            ? elem
            : JsonSerializer.SerializeToElement(nextState.Payload, WireOptions);
        await Assert.That(upgraded.GetProperty("currency").GetString()).IsEqualTo("USD");
        await Assert.That(upgraded.GetProperty("taxVerified").GetBoolean()).IsTrue();
        await Assert.That(upgraded.GetProperty("amountCents").GetInt32()).IsEqualTo(1500);
    }

    private static string? GetBaseConnectionString() =>
        Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is { Length: > 0 } conn ? conn : null;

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
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using (var genCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ($1, $2, $3)
            ON CONFLICT (tenant, scope) DO UPDATE SET generation = EXCLUDED.generation
            """,
            conn))
        {
            genCmd.Parameters.AddWithValue(tenant);
            genCmd.Parameters.AddWithValue(scope);
            genCmd.Parameters.AddWithValue(generation);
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
        intentCmd.Parameters.AddWithValue(tenant);
        intentCmd.Parameters.AddWithValue(invocationId);
        intentCmd.Parameters.AddWithValue(scope);
        intentCmd.Parameters.AddWithValue(generation);
        intentCmd.Parameters.AddWithValue("op-" + invocationId.ToString("N"));
        intentCmd.Parameters.AddWithValue(new byte[32]);
        intentCmd.Parameters.AddWithValue(workId);
        intentCmd.Parameters.AddWithValue(leaseId);
        await intentCmd.ExecuteNonQueryAsync();
    }

    private static async Task RotateActiveAllocatorLeaseAsync(
        string connectionString,
        string tenant,
        Guid invocationId,
        Guid workId,
        Guid newLeaseId)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            """
            UPDATE bifrost_allocation.intent
            SET lease_id = $4,
                lease_expires_at = clock_timestamp() + interval '5 minutes'
            WHERE tenant = $1 AND invocation_id = $2 AND work_id = $3
            """,
            conn);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(invocationId);
        cmd.Parameters.AddWithValue(workId);
        cmd.Parameters.AddWithValue(newLeaseId);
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
        await app.StartAsync();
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
        await app.StartAsync();
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private sealed record OrderInput(int Amount);

    private sealed record OrderOutput(int FinalTotal);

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
            await this.App.StopAsync();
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
            await using (var conn = new NpgsqlConnection(baseConnectionString))
            {
                await conn.OpenAsync();
                await using var cmd = new NpgsqlCommand($"CREATE DATABASE \"{dbName}\"", conn);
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
            using (var pooled = new NpgsqlConnection(this.ConnectionString))
            {
                NpgsqlConnection.ClearPool(pooled);
            }

            await using var conn = new NpgsqlConnection(this.adminConnectionString);
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{this.dbName}\" WITH (FORCE)", conn);
            await cmd.ExecuteNonQueryAsync();
        }
    }
}
