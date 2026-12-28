// =============================================================================
// <copyright file="ServerDeploymentRegistryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Tests;

public sealed partial class ServerDeploymentRegistryTests
{
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    [Test]
    public async Task DeploymentRegistryValidatesUpcastersPinsInFlightRunsAcrossRolloutsAndTracksDrainToCompletion()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        string serviceJson = BuildPortableServiceJson();

        int v1SignalsHandled = 0;
        int v2StartsHandled = 0;

        await using var workerV1 = await StartSdkWorkerAsync("orders-v1", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddBindingDescriptor("orders.fairness", ["orders.state"], "bifrost.fairness_key", "/customerTier")
                .AddWorkflowEvaluator("rollout-flow", 1, "orders.state", 1, (item, _) =>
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
                                NextNode = "park",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }

                    if (item.EvaluateKind == BindingEvaluateKindV1.SignalDelivered)
                    {
                        Interlocked.Increment(ref v1SignalsHandled);
                        var donePayload = JsonSerializer.SerializeToElement(new { handledBy = "v1" }, WireOptions);
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 1,
                                NextState = MakeEnvelope("orders.state", 1, donePayload),
                                NextNode = null,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                });
        });

        await using var workerV2MissingUpcaster = await StartSdkWorkerAsync("orders-v2-broken", registry =>
        {
            registry.AddPortableServiceJson(serviceJson);
        });

        await using var workerV2Valid = await StartSdkWorkerAsync("orders-v2", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddUpcaster(new OrdersStateV1ToV2Upcaster())
                .AddWorkflowEvaluator("rollout-flow", 1, "orders.state", 2, (item, _) =>
                {
                    if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                    {
                        Interlocked.Increment(ref v2StartsHandled);
                        var donePayload = JsonSerializer.SerializeToElement(new { handledBy = "v2", schema = 2 }, WireOptions);
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = 0,
                                NextState = MakeEnvelope("orders.state", 2, donePayload),
                                NextNode = null,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            },
                        });
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                });
        });

        await using var server = await StartServerHostAsync(db.ConnectionString);
        using var client = CreateHttp2Client(server.BaseUri, "tenant-rollout");

        var regV1Resp = await client.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "dep-v1",
                BaseUri = workerV1.BaseUri,
                StateSchemaVersions = new Dictionary<string, int>(StringComparer.Ordinal) { ["orders.state"] = 1 },
            }));
        await Assert.That(regV1Resp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var startRun1 = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "rollout-flow",
                WorkflowVersion = 1,
                Scope = "run-pinned-to-v1",
                InitialState = MakeEnvelope("orders.state", 1, JsonSerializer.SerializeToElement(new { customerTier = "gold" }, WireOptions)),
            }));
        await Assert.That(startRun1.StatusCode).IsEqualTo(HttpStatusCode.Created);
        var run1Snap = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await startRun1.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(run1Snap.DeploymentId).IsEqualTo("dep-v1");
        await Assert.That(run1Snap.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);

        var regBrokenResp = await client.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "dep-v2-broken",
                BaseUri = workerV2MissingUpcaster.BaseUri,
                StateSchemaVersions = new Dictionary<string, int>(StringComparer.Ordinal) { ["orders.state"] = 2 },
            }));
        await Assert.That(regBrokenResp.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);

        var immutabilityResp = await client.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "dep-v1",
                BaseUri = workerV2Valid.BaseUri,
            }));
        await Assert.That(immutabilityResp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        var regV2Resp = await client.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = "dep-v2",
                BaseUri = workerV2Valid.BaseUri,
                StateSchemaVersions = new Dictionary<string, int>(StringComparer.Ordinal) { ["orders.state"] = 2 },
            }));
        await Assert.That(regV2Resp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var drainStartResp = await client.PostAsync("/bifrost/v1/deployments/dep-v1:drain", new ByteArrayContent([]));
        await Assert.That(drainStartResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var drainBeforeFinish = (await JsonSerializer.DeserializeAsync<ServerDeploymentStatus>(
            await drainStartResp.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(drainBeforeFinish.Draining).IsTrue();
        await Assert.That(drainBeforeFinish.ActiveWorkflowRuns).IsEqualTo(1);
        await Assert.That(drainBeforeFinish.IsSafeToRetire).IsFalse();

        var forceDrainingStart = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "rollout-flow",
                WorkflowVersion = 1,
                Scope = "run-rejected-draining",
                DeploymentId = "dep-v1",
                InitialState = MakeEnvelope("orders.state", 1, JsonSerializer.SerializeToElement(new { customerTier = "silver" }, WireOptions)),
            }));
        await Assert.That(forceDrainingStart.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        var startRun2 = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "rollout-flow",
                WorkflowVersion = 1,
                Scope = "run-auto-routed-v2",
                InitialState = MakeEnvelope("orders.state", 2, JsonSerializer.SerializeToElement(new { customerTier = "platinum" }, WireOptions)),
            }));
        await Assert.That(startRun2.StatusCode).IsEqualTo(HttpStatusCode.Created);
        var run2Snap = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await startRun2.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(run2Snap.DeploymentId).IsEqualTo("dep-v2");
        await Assert.That(run2Snap.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(v2StartsHandled).IsEqualTo(1);

        var sigRun1 = await client.PostAsync(
            "/bifrost/v1/workflows:signal",
            JsonContent(new ServerWorkflowSignalRequest
            {
                WorkflowName = "rollout-flow",
                WorkflowVersion = 1,
                Scope = "run-pinned-to-v1",
                SignalName = "release",
                DeduplicationId = "sig-release-1",
                Payload = new { ok = true },
            }));
        await Assert.That(sigRun1.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var run1Done = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await sigRun1.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(run1Done.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(run1Done.DeploymentId).IsEqualTo("dep-v1");
        await Assert.That(v1SignalsHandled).IsEqualTo(1);

        var drainAfterFinishResp = await client.GetAsync("/bifrost/v1/deployments/dep-v1/drain");
        await Assert.That(drainAfterFinishResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var drainAfterFinish = (await JsonSerializer.DeserializeAsync<ServerDeploymentStatus>(
            await drainAfterFinishResp.Content.ReadAsStreamAsync(),
            WireOptions)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(drainAfterFinish.ActiveWorkflowRuns).IsEqualTo(0);
        await Assert.That(drainAfterFinish.ActiveLeasedSteps).IsEqualTo(0);
        await Assert.That(drainAfterFinish.IsSafeToRetire).IsTrue();
    }

    [Test]
    public async Task SyncTenantFromDatabaseCoalescesPostArrivalSnapshotIsolatesCancellationAndSkipsNoOpEndpointRebuilds()
    {
        string? rawConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(rawConn), "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = rawConn!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        string serviceJson = BuildPortableServiceJson();

        int v1HitsAfterDrain = 0;
        int v2HitsAfterDrain = 0;
        int drainedFlag = 0;

        await using var workerV1 = await StartSdkWorkerAsync("orders-v1", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddWorkflowEvaluator("rollout-flow", 1, "orders.state", 1, (item, _) =>
                {
                    if (Volatile.Read(ref drainedFlag) != 0)
                    {
                        Interlocked.Increment(ref v1HitsAfterDrain);
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1
                    {
                        ItemId = item.ItemId,
                        Succeeded = true,
                        Continuation = new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = 0,
                            NextState = item.CurrentState ?? throw new InvalidOperationException("Expected non-null value."),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        },
                    });
                });
        });

        await using var workerV2 = await StartSdkWorkerAsync("orders-v2", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddRawJobHandler("rollout-job", 1, (_, input, _) => ValueTask.FromResult(input))
                .AddWorkflowEvaluator("rollout-flow", 1, "orders.state", 1, (item, _) =>
                {
                    if (Volatile.Read(ref drainedFlag) != 0)
                    {
                        Interlocked.Increment(ref v2HitsAfterDrain);
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1
                    {
                        ItemId = item.ItemId,
                        Succeeded = true,
                        Continuation = new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = 0,
                            NextState = TestValue.Required(item.CurrentState),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        },
                    });
                });
        });

        await using var replica1 = await StartServerHostAsync(db.ConnectionString);
        await using var replica2 = await StartServerHostAsync(db.ConnectionString);
        var reg1 = replica1.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var reg2 = replica2.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var runtime2 = replica2.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await reg1.RegisterDeploymentAsync("tenant-sync", new ServerRegisterDeploymentRequest
        {
            DeploymentId = "dep-v1",
            BaseUri = workerV1.BaseUri,
        });
        await reg1.RegisterDeploymentAsync("tenant-sync", new ServerRegisterDeploymentRequest
        {
            DeploymentId = "dep-v2",
            BaseUri = workerV2.BaseUri,
        });

        await reg2.SyncTenantFromDatabaseAsync("tenant-sync", CancellationToken.None);
        long rebuildsAfterFirstSync = reg2.EndpointRebuildCount;
        long queriesAfterFirstSync = reg2.DatabaseSyncQueryCount;
        await Assert.That(rebuildsAfterFirstSync).IsEqualTo(1L);

        await reg2.SyncTenantFromDatabaseAsync("tenant-sync", CancellationToken.None);
        await Assert.That(reg2.DatabaseSyncQueryCount).IsEqualTo(queriesAfterFirstSync + 1);
        await Assert.That(reg2.EndpointRebuildCount).IsEqualTo(rebuildsAfterFirstSync);

        await using var dbRace = await PrivateDatabase.CreateAsync(baseConn);
        await using var r1 = await StartServerHostAsync(dbRace.ConnectionString);
        await using var r2 = await StartServerHostAsync(dbRace.ConnectionString);
        var r1Reg = r1.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var r2Reg = r2.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var r2Runtime = r2.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await r1Reg.RegisterDeploymentAsync("tenant-d2", new ServerRegisterDeploymentRequest
        {
            DeploymentId = "dep-v1",
            BaseUri = workerV1.BaseUri,
        });
        await r2Reg.SyncTenantFromDatabaseAsync("tenant-d2", CancellationToken.None);

        var gen1SnapshotOpened = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseGen1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int hookCalls = 0;
        r2Reg.AfterTenantSyncSnapshotForTesting = async _ =>
        {
            if (Interlocked.Increment(ref hookCalls) != 1)
            {
                return;
            }

            gen1SnapshotOpened.TrySetResult();
            await releaseGen1.Task.WaitAsync(TimeSpan.FromSeconds(5));
        };

        long baselineQueries = r2Reg.DatabaseSyncQueryCount;

        Task callerA = r2Reg.SyncTenantFromDatabaseAsync("tenant-d2", CancellationToken.None);
        await gen1SnapshotOpened.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await r1Reg.RegisterDeploymentAsync("tenant-d2", new ServerRegisterDeploymentRequest
        {
            DeploymentId = "dep-v2",
            BaseUri = workerV2.BaseUri,
        });
        _ = await r1Reg.MarkDrainingAsync("tenant-d2", "dep-v1");
        Volatile.Write(ref drainedFlag, 1);

        using var ctsD = new CancellationTokenSource();
        var initEnvelope = MakeEnvelope("orders.state", 1, JsonSerializer.SerializeToElement(new { customerTier = "gold" }, WireOptions));
        Task<ServerWorkflowSnapshot> callerB = r2Runtime.StartWorkflowAsync("tenant-d2", new ServerWorkflowStartRequest
        {
            WorkflowName = "rollout-flow",
            WorkflowVersion = 1,
            Scope = "run-b",
            InitialState = initEnvelope,
        }).AsTask();
        Task<ServerWorkflowSnapshot> callerC = r2Runtime.StartWorkflowAsync("tenant-d2", new ServerWorkflowStartRequest
        {
            WorkflowName = "rollout-flow",
            WorkflowVersion = 1,
            Scope = "run-c",
            InitialState = initEnvelope,
        }).AsTask();
        Task callerD = r2Reg.SyncTenantFromDatabaseAsync("tenant-d2", ctsD.Token);

        await ctsD.CancelAsync();
        bool dCancelled = false;
        try
        {
            await callerD;
        }
        catch (TaskCanceledException)
        {
            dCancelled = true;
        }

        await Assert.That(dCancelled).IsTrue();
        await Assert.That(callerB.IsCompleted).IsFalse();

        releaseGen1.TrySetResult();
        await callerA;
        var snapB = await callerB.WaitAsync(TimeSpan.FromSeconds(5));
        var snapC = await callerC.WaitAsync(TimeSpan.FromSeconds(5));

        await Assert.That(snapB.DeploymentId).IsEqualTo("dep-v2");
        await Assert.That(snapC.DeploymentId).IsEqualTo("dep-v2");
        await Assert.That(Volatile.Read(ref v1HitsAfterDrain)).IsEqualTo(0);
        await Assert.That(Volatile.Read(ref v2HitsAfterDrain)).IsEqualTo(2);
        await Assert.That(r2Reg.DatabaseSyncQueryCount - baselineQueries).IsEqualTo(2L);

        using var bomClient = CreateHttp2Client(r2.BaseUri, "tenant-d2");
        string paddedNote = new('x', 8500);
        var bomWfStart = new ServerWorkflowStartRequest
        {
            WorkflowName = "rollout-flow",
            WorkflowVersion = 1,
            Scope = "run-bom-fragmented",
            InitialState = MakeEnvelope("orders.state", 1, JsonSerializer.SerializeToElement(new { customerTier = "gold", note = paddedNote }, WireOptions)),
        };
        using var bomWfResp = await bomClient.PostAsync(
            "/bifrost/v1/workflows:start",
            new BomFragmentedJsonContent(JsonSerializer.SerializeToUtf8Bytes(bomWfStart, WireOptions)));
        await Assert.That(bomWfResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var bomJobStart = new ServerJobStartRequest
        {
            JobName = "rollout-job",
            JobVersion = 1,
            OperationKey = "op-bom-fragmented-job",
            DeploymentId = "dep-v2",
            Input = new { note = paddedNote },
        };
        using var bomJobResp = await bomClient.PostAsync(
            "/bifrost/v1/jobs:start",
            new BomFragmentedJsonContent(JsonSerializer.SerializeToUtf8Bytes(bomJobStart, WireOptions)));
        await Assert.That(bomJobResp.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
    }

    [Test]
    public async Task NotifyInvalidationCutsSteadyStateFingerprintProbesByOverNinetyFivePercentWithSmallPoolTtlFallbackAndSyncOnMiss()
    {
        string? rawConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(rawConn), "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = rawConn!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        string serviceJson = BuildPortableServiceJson();
        int v1PostDrainEvaluations = 0;
        int v2PostDrainEvaluations = 0;
        int v1Drained = 0;

        await using var workerV1 = await StartSdkWorkerAsync("notify-v1", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddRawJobHandler("rollout-job", 1, (_, input, _) => ValueTask.FromResult(input))
                .AddWorkflowEvaluator("rollout-flow", 1, "orders.state", 1, (item, _) =>
                {
                    if (Volatile.Read(ref v1Drained) != 0)
                    {
                        Interlocked.Increment(ref v1PostDrainEvaluations);
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1
                    {
                        ItemId = item.ItemId,
                        Succeeded = true,
                        Continuation = new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = 0,
                            NextState = item.CurrentState ?? throw new InvalidOperationException("Expected non-null value."),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        },
                    });
                });
        });

        await using var workerV2 = await StartSdkWorkerAsync("notify-v2", registry =>
        {
            registry
                .AddPortableServiceJson(serviceJson)
                .AddRawJobHandler("rollout-job", 1, (_, input, _) => ValueTask.FromResult(input))
                .AddWorkflowEvaluator("rollout-flow", 1, "orders.state", 1, (item, _) =>
                {
                    if (Volatile.Read(ref v1Drained) != 0)
                    {
                        Interlocked.Increment(ref v2PostDrainEvaluations);
                    }

                    return ValueTask.FromResult(new BindingEvaluateResultV1
                    {
                        ItemId = item.ItemId,
                        Succeeded = true,
                        Continuation = new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = 0,
                            NextState = TestValue.Required(item.CurrentState),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        },
                    });
                });
        });

        await using var replicaA = await StartServerHostAsync(db.ConnectionString);
        await using var replicaB = await StartServerHostAsync(db.ConnectionString);
        var regA = replicaA.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var regB = replicaB.App.Services.GetRequiredService<ServerDeploymentRegistry>();
        var runtimeB = replicaB.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        await regA.RegisterDeploymentAsync("tenant-notify", new ServerRegisterDeploymentRequest
        {
            DeploymentId = "dep-v1",
            BaseUri = workerV1.BaseUri,
        });

        var warm = await regB.TryResolveWorkflowForNewStartAsync(
            "tenant-notify",
            "rollout-flow",
            1,
            deploymentOverride: null,
            CancellationToken.None);
        await Assert.That(warm.Found).IsTrue();
        await Assert.That(warm.DeploymentId).IsEqualTo("dep-v1");

        long queriesBeforeSteadyBatch = regB.DatabaseSyncQueryCount;
        const int steadyBatchLookups = 2_048;
        for (int i = 0; i < steadyBatchLookups; i++)
        {
            var resolved = await regB.TryResolveWorkflowForNewStartAsync(
                "tenant-notify",
                "rollout-flow",
                1,
                deploymentOverride: null,
                CancellationToken.None);
            await Assert.That(resolved.Found).IsTrue();
            await Assert.That(resolved.DeploymentId).IsEqualTo("dep-v1");
        }

        long steadyBatchQueries = regB.DatabaseSyncQueryCount - queriesBeforeSteadyBatch;
        await Assert.That(steadyBatchQueries).IsLessThanOrEqualTo(2L);

        await regA.RegisterDeploymentAsync("tenant-notify", new ServerRegisterDeploymentRequest
        {
            DeploymentId = "dep-v2",
            BaseUri = workerV2.BaseUri,
        });
        _ = await regA.MarkDrainingAsync("tenant-notify", "dep-v1");
        Volatile.Write(ref v1Drained, 1);

        using (var pollCts = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
        {
            while (true)
            {
                var observed = await regB.TryResolveWorkflowForNewStartAsync(
                    "tenant-notify",
                    "rollout-flow",
                    1,
                    deploymentOverride: null,
                    pollCts.Token);
                if (observed.Found && string.Equals(observed.DeploymentId, "dep-v2", StringComparison.Ordinal))
                {
                    break;
                }

                await Task.Yield();
            }
        }

        var initEnvelope = MakeEnvelope(
            "orders.state",
            1,
            JsonSerializer.SerializeToElement(new { customerTier = "platinum" }, WireOptions));
        var postRolloutSnap = await runtimeB.StartWorkflowAsync("tenant-notify", new ServerWorkflowStartRequest
        {
            WorkflowName = "rollout-flow",
            WorkflowVersion = 1,
            Scope = "notify-cutover-1",
            InitialState = initEnvelope,
        });
        await Assert.That(postRolloutSnap.DeploymentId).IsEqualTo("dep-v2");
        await Assert.That(Volatile.Read(ref v1PostDrainEvaluations)).IsEqualTo(0);
        await Assert.That(Volatile.Read(ref v2PostDrainEvaluations)).IsEqualTo(1);

        var smallPoolBuilder = new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            Pooling = true,
            MaxPoolSize = 2,
        };
        await using var smallDataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(smallPoolBuilder.ConnectionString);
        var smallEndpoints = new ServerHandlerEndpointRegistry();
        using var smallHttpClient = new HttpClient(new SocketsHttpHandler { EnableMultipleHttp2Connections = true });
        await using var smallBindings = new HttpRemoteContinuationBindings(smallHttpClient, smallEndpoints);
        long syntheticTicks = Stopwatch.GetTimestamp();
        using var smallReg = new ServerDeploymentRegistry(smallDataSource, smallEndpoints, smallBindings, smallHttpClient)
        {
            TimestampProvider = () => Volatile.Read(ref syntheticTicks),
        };

        await regA.RegisterDeploymentAsync("tenant-small-pool", new ServerRegisterDeploymentRequest
        {
            DeploymentId = "small-v1",
            BaseUri = workerV1.BaseUri,
        });

        var smallWarm = await smallReg.TryResolveWorkflowForNewStartAsync(
            "tenant-small-pool",
            "rollout-flow",
            1,
            deploymentOverride: null,
            CancellationToken.None);
        await Assert.That(smallWarm.Found).IsTrue();
        await Assert.That(smallWarm.DeploymentId).IsEqualTo("small-v1");

        long smallQueriesBeforeTtlHits = smallReg.DatabaseSyncQueryCount;
        for (int i = 0; i < 8; i++)
        {
            var ttlHit = await smallReg.TryResolveWorkflowForNewStartAsync(
                "tenant-small-pool",
                "rollout-flow",
                1,
                deploymentOverride: null,
                CancellationToken.None);
            await Assert.That(ttlHit.DeploymentId).IsEqualTo("small-v1");
        }

        await Assert.That(smallReg.DatabaseSyncQueryCount - smallQueriesBeforeTtlHits).IsEqualTo(0L);

        await regA.RegisterDeploymentAsync("tenant-small-pool", new ServerRegisterDeploymentRequest
        {
            DeploymentId = "small-v2",
            BaseUri = workerV2.BaseUri,
        });

        var missSync = await smallReg.TryResolveWorkflowForNewStartAsync(
            "tenant-small-pool",
            "rollout-flow",
            1,
            deploymentOverride: "small-v2",
            CancellationToken.None);
        await Assert.That(missSync.Found).IsTrue();
        await Assert.That(missSync.DeploymentId).IsEqualTo("small-v2");

        _ = await regA.MarkDrainingAsync("tenant-small-pool", "small-v1");
        Interlocked.Add(ref syntheticTicks, Stopwatch.Frequency);

        var postTtl = await smallReg.TryResolveWorkflowForNewStartAsync(
            "tenant-small-pool",
            "rollout-flow",
            1,
            deploymentOverride: null,
            CancellationToken.None);
        await Assert.That(postTtl.Found).IsTrue();
        await Assert.That(postTtl.DeploymentId).IsEqualTo("small-v2");

        _ = await regA.MarkDrainingAsync("tenant-small-pool", "small-v2");
        await smallReg.SyncTenantFromDatabaseAsync("tenant-small-pool", CancellationToken.None);

        await regA.RegisterDeploymentAsync("tenant-small-pool", new ServerRegisterDeploymentRequest
        {
            DeploymentId = "small-v3",
            BaseUri = workerV2.BaseUri,
        });

        var autoWorkflowSyncOnDrainingCache = await smallReg.TryResolveWorkflowForNewStartAsync(
            "tenant-small-pool",
            "rollout-flow",
            1,
            deploymentOverride: null,
            CancellationToken.None);
        await Assert.That(autoWorkflowSyncOnDrainingCache.Found).IsTrue();
        await Assert.That(autoWorkflowSyncOnDrainingCache.DeploymentId).IsEqualTo("small-v3");

        _ = await regA.MarkDrainingAsync("tenant-small-pool", "small-v3");
        await smallReg.SyncTenantFromDatabaseAsync("tenant-small-pool", CancellationToken.None);

        await regA.RegisterDeploymentAsync("tenant-small-pool", new ServerRegisterDeploymentRequest
        {
            DeploymentId = "small-v4",
            BaseUri = workerV2.BaseUri,
        });

        string? autoJobSyncOnDrainingCache = await smallReg.TryResolveJobDeploymentForNewStartAsync(
            "tenant-small-pool",
            "rollout-job",
            1,
            deploymentOverride: null,
            CancellationToken.None);
        await Assert.That(autoJobSyncOnDrainingCache).IsEqualTo("small-v4");
    }

    private static string BuildPortableServiceJson()
    {
        var compiled = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "orders-rollout",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("rollout-flow", 1),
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
        }).Service ?? throw new InvalidOperationException("Expected non-null value.");
        return compiled.PortableJson;
    }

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

    private static HttpClient CreateHttp2Client(Uri baseUri, string tenant)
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

    private static async Task<RunningApp> StartSdkWorkerAsync(string deploymentName, Action<BifrostHandlerRegistry> configure)
    {
        var builder = WebApplication.CreateSlimBuilder();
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

    private static async Task<RunningApp> StartServerHostAsync(string connectionString)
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
            opts.DefaultPoolCapacity = 32;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });
        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private sealed class OrdersStateV1ToV2Upcaster : IWorkflowStateUpcaster
    {
        public string SchemaId => "orders.state";

        public int FromVersion => 1;

        public int ToVersion => 2;

        public JsonElement Upcast(JsonElement priorState) => priorState.Clone();
    }

    private sealed class BomFragmentedJsonContent : HttpContent
    {
        private readonly byte[] utf8;

        public BomFragmentedJsonContent(byte[] utf8)
        {
            this.utf8 = utf8;
            this.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        }

        protected override async Task SerializeToStreamAsync(Stream stream, TransportContext? context)
        {
            await stream.WriteAsync(new byte[] { 0xEF, 0xBB, 0xBF });
            await stream.FlushAsync();
            await Task.Yield();
            for (int offset = 0; offset < this.utf8.Length; offset += 113)
            {
                int count = Math.Min(113, this.utf8.Length - offset);
                await stream.WriteAsync(this.utf8.AsMemory(offset, count));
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
            string dbName = $"bifrost_dep_{Guid.NewGuid():N}";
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
