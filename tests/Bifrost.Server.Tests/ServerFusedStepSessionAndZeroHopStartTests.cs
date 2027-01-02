// =============================================================================
// <copyright file="ServerFusedStepSessionAndZeroHopStartTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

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
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class ServerFusedStepSessionAndZeroHopStartTests
{
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    [Test]
    public async Task FusedStepSessionCompletesThreeStepWorkflowInOneHttp2SessionWithZeroBindingEvaluateHops()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var server = await StartServerHostAsync(db.ConnectionString);
        var worker = server.OwnWorker(await StartThreeStepWorkerAsync(
            "fused-worker",
            server.BaseUri,
            enableFusedSession: true,
            registerStartDescriptor: true));

        using var client = CreateHttp2Client(server.BaseUri, "tenant-fused");
        await RegisterDeploymentAsync(client, "dep-fused", worker.BaseUri);

        var executor = server.App.Services.GetRequiredService<HttpStepExecutor>();
        var remoteBindings = server.App.Services.GetRequiredService<HttpRemoteContinuationBindings>();

        var snapshot = await StartAndAttachAsync(client, "run-1", schemaVersion: 1);
        await Assert.That(snapshot.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(ReadCompletedSteps(snapshot.State)).IsEqualTo(3);
        await Assert.That(executor.OpenedSessionCount).IsEqualTo(1);
        await Assert.That(executor.ContinuedSessionStepCount).IsEqualTo(2);
        await Assert.That(remoteBindings.SentBatchCount).IsEqualTo(0);
    }

    [Test]
    public async Task WorkflowStartBatchAdmitsMultipleWorkflowsAndZeroHopFallsBackToBindingsEvaluateOnSchemaMismatch()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var server = await StartServerHostAsync(db.ConnectionString);
        int evaluatorCalls = 0;
        var worker = server.OwnWorker(await StartThreeStepWorkerAsync(
            "batch-worker",
            server.BaseUri,
            enableFusedSession: true,
            registerStartDescriptor: true,
            onWorkflowEvaluatorStart: () => Interlocked.Increment(ref evaluatorCalls)));

        using var client = CreateHttp2Client(server.BaseUri, "tenant-batch");
        await RegisterDeploymentAsync(client, "dep-batch", worker.BaseUri);

        var remoteBindings = server.App.Services.GetRequiredService<HttpRemoteContinuationBindings>();
        var batchRequests = Enumerable.Range(1, 4)
            .Select(idx => new ServerWorkflowStartRequest
            {
                WorkflowName = "three-steps",
                WorkflowVersion = 1,
                Scope = $"batch-run-{idx}",
                OperationKey = $"op-batch-{idx}",
                InitialState = MakeFlowEnvelope(idx, completedSteps: 0, schemaVersion: 1),
            })
            .ToArray();

        using var batchResp = await client.PostAsync("/bifrost/v1/workflows:start-batch", JsonContent(batchRequests));
        await Assert.That(batchResp.StatusCode).IsEqualTo(HttpStatusCode.Created);
        using (var batchDoc = JsonDocument.Parse(await batchResp.Content.ReadAsStringAsync()))
        {
            await Assert.That(batchDoc.RootElement.GetProperty("snapshots").GetArrayLength()).IsEqualTo(4);
        }

        for (int idx = 1; idx <= 4; idx++)
        {
            var settled = await AttachWorkflowAsync(client, $"batch-run-{idx}");
            await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(ReadCompletedSteps(settled.State)).IsEqualTo(3);
        }

        await Assert.That(remoteBindings.SentBatchCount).IsEqualTo(0);
        await Assert.That(Volatile.Read(ref evaluatorCalls)).IsEqualTo(0);

        var fallbackSnapshot = await StartAndAttachAsync(client, "schema-v2-fallback", schemaVersion: 2);
        await Assert.That(fallbackSnapshot.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(ReadCompletedSteps(fallbackSnapshot.State)).IsEqualTo(3);
        await Assert.That(remoteBindings.SentBatchCount).IsEqualTo(1);
        await Assert.That(Volatile.Read(ref evaluatorCalls)).IsEqualTo(1);
    }

    [Test]
    public async Task LegacyWorkerWithoutFusedSessionCapabilityFallsBackToUnaryStepsExecute()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var server = await StartServerHostAsync(db.ConnectionString);
        var legacyWorker = server.OwnWorker(await StartThreeStepWorkerAsync(
            "legacy-worker",
            server.BaseUri,
            enableFusedSession: false,
            registerStartDescriptor: false));

        using var client = CreateHttp2Client(server.BaseUri, "tenant-legacy");
        await RegisterDeploymentAsync(client, "dep-legacy", legacyWorker.BaseUri);

        var executor = server.App.Services.GetRequiredService<HttpStepExecutor>();
        var snapshot = await StartAndAttachAsync(client, "legacy-run-1", schemaVersion: 1);
        await Assert.That(snapshot.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(ReadCompletedSteps(snapshot.State)).IsEqualTo(3);
        await Assert.That(executor.OpenedSessionCount).IsEqualTo(0);
    }

    [Test]
    public async Task MidSessionUnconfirmedExternalEffectPermitQuarantinesVisitInReviewRequiredWithoutExecutingStep3()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var server = await StartServerHostAsync(db.ConnectionString);
        int step3Calls = 0;

        using var callbackClient = CreateHttp2Client(server.BaseUri, "tenant-fence");
        var worker = server.OwnWorker(await StartThreeStepWorkerAsync(
            "fence-worker",
            server.BaseUri,
            enableFusedSession: true,
            registerStartDescriptor: true,
            customStepHook: async (ctx, req, ct) =>
            {
                if (req.StepOrdinal == 2)
                {
                    var authPayload = new EffectAuthorizeRequestV1
                    {
                        ProtocolVersion = "1.0",
                        Tenant = ctx.Tenant,
                        InvocationId = ctx.InvocationId,
                        WorkId = ctx.WorkId,
                        EffectScope = ctx.EffectScope,
                        LeaseToken = ctx.LeaseToken,
                        EffectKey = "stripe:charge:step2",
                        Resource = "stripe.charges",
                        PayloadDigest = "sha256:1111111111111111111111111111111111111111111111111111111111111111",
                    };
                    using var authResp = await callbackClient.PostAsync("/bifrost/v1/effects:authorize", JsonContent(authPayload), ct);
                    if (!authResp.IsSuccessStatusCode)
                    {
                        throw new InvalidOperationException($"Unexpected authorize failure: {(int)authResp.StatusCode}");
                    }
                }
                else if (req.StepOrdinal == 3)
                {
                    Interlocked.Increment(ref step3Calls);
                }
            }));

        using var client = CreateHttp2Client(server.BaseUri, "tenant-fence");
        await RegisterDeploymentAsync(client, "dep-fence", worker.BaseUri);

        var snapshot = await StartAndAttachAsync(client, "fence-run-1", schemaVersion: 1);
        await Assert.That(snapshot.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(Volatile.Read(ref step3Calls)).IsEqualTo(0);
    }

    [Test]
    public async Task MidSessionRetryableFailureClosesSessionReplaysCommittedMemoAndCompletes()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var server = await StartServerHostAsync(db.ConnectionString);
        int memoExecutions = 0;
        int step2Attempts = 0;

        var worker = server.OwnWorker(await StartThreeStepWorkerAsync(
            "retry-worker",
            server.BaseUri,
            enableFusedSession: true,
            registerStartDescriptor: true,
            customStepHook: async (ctx, req, ct) =>
            {
                if (req.StepOrdinal != 2)
                {
                    return;
                }

                int attemptOrd = Interlocked.Increment(ref step2Attempts);
                int memoVal = await ctx.RunAsync(
                    "step2-submemo",
                    _ =>
                    {
                        Interlocked.Increment(ref memoExecutions);
                        return ValueTask.FromResult(42);
                    },
                    cancellationToken: ct);
                if (memoVal != 42)
                {
                    throw new InvalidOperationException("Unexpected memo value.");
                }

                if (attemptOrd == 1)
                {
                    throw new InvalidOperationException("Simulated transient step-2 failure.");
                }
            }));

        using var client = CreateHttp2Client(server.BaseUri, "tenant-retry");
        await RegisterDeploymentAsync(client, "dep-retry", worker.BaseUri);

        var snapshot = await StartAndAttachAsync(client, "retry-run-1", schemaVersion: 1);
        await Assert.That(snapshot.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(ReadCompletedSteps(snapshot.State)).IsEqualTo(3);
        await Assert.That(Volatile.Read(ref step2Attempts)).IsEqualTo(2);
        await Assert.That(Volatile.Read(ref memoExecutions)).IsEqualTo(1);
    }

    [Test]
    public async Task MidSessionOperatorPauseCancelsActiveDuplexSessionViaRstStream()
    {
        if (Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is not { Length: > 0 } baseConn)
        {
            return;
        }

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var server = await StartServerHostAsync(db.ConnectionString);
        var step2Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var step2Cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var worker = server.OwnWorker(await StartThreeStepWorkerAsync(
            "cancel-worker",
            server.BaseUri,
            enableFusedSession: true,
            registerStartDescriptor: true,
            customStepHook: async (_, req, ct) =>
            {
                if (req.StepOrdinal != 2)
                {
                    return;
                }

                step2Entered.TrySetResult();
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(30), ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    step2Cancelled.TrySetResult();
                    throw;
                }
            }));

        using var client = CreateHttp2Client(server.BaseUri, "tenant-cancel");
        await RegisterDeploymentAsync(client, "dep-cancel", worker.BaseUri);

        using var startResp = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "three-steps",
                WorkflowVersion = 1,
                Scope = "pause-mid-session",
                OperationKey = "op-pause-mid-session",
                InitialState = MakeFlowEnvelope(1, completedSteps: 0, schemaVersion: 1),
            }));
        await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        await step2Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

        using var pauseResp = await client.PostAsync(
            "/bifrost/v1/workflows:pause",
            JsonContent(new ServerWorkflowPauseRequest
            {
                WorkflowName = "three-steps",
                WorkflowVersion = 1,
                Scope = "pause-mid-session",
                Actor = "ops-test",
                Reason = "pause mid duplex session",
            }));
        await Assert.That(pauseResp.StatusCode).IsEqualTo(HttpStatusCode.OK);

        await step2Cancelled.Task.WaitAsync(TimeSpan.FromSeconds(10));

        using var queryResp = await client.GetAsync("/bifrost/v1/workflows/three-steps/1:query?scope=pause-mid-session");
        await Assert.That(queryResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var queried = JsonSerializer.Deserialize<ServerWorkflowSnapshot>(await queryResp.Content.ReadAsStringAsync(), WireOptions);
        await Assert.That(queried).IsNotNull();
        await Assert.That(queried!.Status).IsEqualTo(ServerWorkflowRunStatus.Paused);
    }

    [Test]
    public async Task ReusableStepSessionPoolExecutes200StandaloneJobsAnd50WorkflowsWithBoundedStreamsAndSurvivesFaults()
    {
        var baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(baseConn), "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        await using var db = await PrivateDatabase.CreateAsync(baseConn!);
        await using var server = await StartServerHostAsync(db.ConnectionString);
        int faultAttempts = 0;
        var pauseCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pauseEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = server.OwnWorker(await StartThreeStepWorkerAsync(
            "reusable-pool-worker",
            server.BaseUri,
            enableFusedSession: true,
            registerStartDescriptor: true,
            registerStandaloneEchoJob: (input, ct) =>
            {
                _ = ct;
                if (input == -1 && Interlocked.Increment(ref faultAttempts) == 1)
                {
                    throw new InvalidOperationException("Injected standalone failure on pooled channel.");
                }

                return ValueTask.FromResult(input + 1);
            },
            onStep2ScopeHook: async (scope, ct) =>
            {
                if (!string.Equals(scope, "pooled-cancel-run", StringComparison.Ordinal))
                {
                    return;
                }

                using var registration = ct.Register(() => pauseCancelled.TrySetResult());
                pauseEntered.TrySetResult();
                await Task.Delay(TimeSpan.FromSeconds(30), ct);
            }));

        using var client = CreateHttp2Client(server.BaseUri, "tenant-reusable");
        await RegisterDeploymentAsync(client, "dep-reusable", worker.BaseUri);

        var executor = server.App.Services.GetRequiredService<HttpStepExecutor>();
        var dispatcher = server.App.Services.GetRequiredKeyedService<Bifrost.Durable.Allocation.PostgresWorkDispatcher>("default");

        var jobBatch = Enumerable.Range(1, 200)
            .Select(idx => new ServerJobStartRequest
            {
                JobName = "echo-standalone",
                JobVersion = 1,
                OperationKey = $"op-pool-job-{idx}",
                DeploymentId = "dep-reusable",
                Input = idx,
            })
            .ToArray();
        using (var jobBatchResp = await client.PostAsync("/bifrost/v1/jobs:start-batch", JsonContent(jobBatch)))
        {
            await Assert.That(jobBatchResp.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
        }

        await WaitDispatcherCompletedAsync(dispatcher, 200);

        var workflowTasks = Enumerable.Range(1, 50)
            .Select(idx => StartAndAttachAsync(client, $"pool-wf-{idx}", schemaVersion: 1))
            .ToArray();
        var snapshots = await Task.WhenAll(workflowTasks);
        for (int i = 0; i < snapshots.Length; i++)
        {
            await Assert.That(snapshots[i].Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(ReadCompletedSteps(snapshots[i].State)).IsEqualTo(3);
        }

        await Assert.That(executor.OpenedSessionCount).IsLessThanOrEqualTo(32);
        await Assert.That(executor.ReusedSessionExecutionCount).IsGreaterThanOrEqualTo(218);
        await Assert.That(executor.ContinuedSessionStepCount).IsEqualTo(100);

        Guid faultId;
        using (var failJobResp = await client.PostAsync(
            "/bifrost/v1/jobs:start",
            JsonContent(new ServerJobStartRequest
            {
                JobName = "echo-standalone",
                JobVersion = 1,
                OperationKey = "op-pool-fault-then-retry",
                DeploymentId = "dep-reusable",
                Input = -1,
            })))
        {
            await Assert.That(failJobResp.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
            faultId = (JsonSerializer.Deserialize<ServerJobStatusReceipt>(await failJobResp.Content.ReadAsStringAsync(), WireOptions) ?? throw new InvalidOperationException("Expected non-null value.")).InvocationId;
        }

        using var retryTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        ServerJobStatusReceipt receipt;
        do
        {
            await Task.Delay(20, retryTimeout.Token);
            using var statusResponse = await client.GetAsync($"/bifrost/v1/jobs/{faultId}", retryTimeout.Token);
            statusResponse.EnsureSuccessStatusCode();
            receipt = JsonSerializer.Deserialize<ServerJobStatusReceipt>(
                await statusResponse.Content.ReadAsStringAsync(retryTimeout.Token),
                WireOptions) ?? throw new InvalidOperationException("Expected non-null value.");
        }
        while (receipt.Status is "Running" or "Pending");

        await Assert.That(receipt.Status).IsEqualTo("Succeeded");
        await Assert.That(((JsonElement)(receipt.Result ?? throw new InvalidOperationException("Expected non-null value."))).GetInt32()).IsEqualTo(0);
        await Assert.That(Volatile.Read(ref faultAttempts)).IsEqualTo(2);
        long abortedBeforePause = executor.AbortedSessionCount;

        using (var startCancelResp = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "three-steps",
                WorkflowVersion = 1,
                Scope = "pooled-cancel-run",
                OperationKey = "op-pooled-cancel-run",
                InitialState = MakeFlowEnvelope(999, completedSteps: 0, schemaVersion: 1),
            })))
        {
            await Assert.That(startCancelResp.StatusCode).IsEqualTo(HttpStatusCode.Created);
        }

        await pauseEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        using (var pauseResp = await client.PostAsync(
            "/bifrost/v1/workflows:pause",
            JsonContent(new ServerWorkflowPauseRequest
            {
                WorkflowName = "three-steps",
                WorkflowVersion = 1,
                Scope = "pooled-cancel-run",
                Actor = "ops-test",
                Reason = "cancel active pooled session",
            })))
        {
            await Assert.That(pauseResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        }

        await pauseCancelled.Task.WaitAsync(TimeSpan.FromSeconds(10));
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (executor.AbortedSessionCount == abortedBeforePause)
        {
            await Task.Delay(10, timeout.Token);
        }

        var postFaultAndCancel = await StartAndAttachAsync(client, "pool-wf-after-cancel", schemaVersion: 1);
        await Assert.That(postFaultAndCancel.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(ReadCompletedSteps(postFaultAndCancel.State)).IsEqualTo(3);
    }

    [Test]
    public async Task ConfiguredPoolAcceptsRestartButRejectsChangedTopology()
    {
        var baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(baseConn), "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        await using var db = await PrivateDatabase.CreateAsync(baseConn!);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await ServerWorkflowRuntime.InitializeStorageAsync(source, defaultPool: "default");
        await ServerWorkflowRuntime.InitializeStorageAsync(source, defaultPool: "default");
        var limits = new Bifrost.Durable.Allocation.AllocationLimits
        {
            Pool = 32,
            PerTenant = 32,
            FairnessKey = new() { Pending = 4096, Concurrency = 4 },
            RelaxedPriority = new(4, 16),
        };
        var error = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await ServerWorkflowRuntime.InitializeStorageAsync(source, defaultPool: "default", limits: limits));
        await Assert.That(error!.Message).Contains("different stored dispatch topology");
    }

    [Test]
    public async Task KeyedRelaxedServerPoolDrainsKeyedJobsWithZeroOpenWorkWritesAndEnforcesPerKeyConcurrency()
    {
        var baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(baseConn), "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        await using var db = await PrivateDatabase.CreateAsync(baseConn!);
        var activePerKey = new System.Collections.Concurrent.ConcurrentDictionary<int, int>();
        int maxObservedPerKey = 0;

        await using var server = await StartKeyedRelaxedServerHostAsync(db.ConnectionString, keyConcurrency: 4);
        var worker = server.OwnWorker(await StartThreeStepWorkerAsync(
            "keyed-relaxed-worker",
            server.BaseUri,
            enableFusedSession: true,
            registerStartDescriptor: true,
            registerStandaloneEchoJob: async (keyOrdinal, ct) =>
            {
                int current = activePerKey.AddOrUpdate(keyOrdinal, 1, static (_, c) => c + 1);
                int snapshotMax;
                do
                {
                    snapshotMax = Volatile.Read(ref maxObservedPerKey);
                }
                while (current > snapshotMax && Interlocked.CompareExchange(ref maxObservedPerKey, current, snapshotMax) != snapshotMax);

                try
                {
                    await Task.Delay(2, ct);
                    return keyOrdinal;
                }
                finally
                {
                    activePerKey.AddOrUpdate(keyOrdinal, 0, static (_, c) => c - 1);
                }
            }));

        using var client = CreateHttp2Client(server.BaseUri, "tenant-keyed");
        await RegisterDeploymentAsync(client, "dep-keyed", worker.BaseUri);

        var dispatcher = server.App.Services.GetRequiredKeyedService<Bifrost.Durable.Allocation.PostgresWorkDispatcher>("default");
        var executor = server.App.Services.GetRequiredService<HttpStepExecutor>();

        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
        var conn = connScope.Connection;
        await using var install = new NpgsqlCommand(
            """
            CREATE TABLE legacy_writes (relation_name text);
            CREATE FUNCTION record_legacy_write() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO legacy_writes VALUES (TG_TABLE_NAME);
                RETURN NULL;
            END;
            $$;
            CREATE TRIGGER record_write AFTER INSERT OR UPDATE OR DELETE ON bifrost_allocation.open_work
                FOR EACH ROW EXECUTE FUNCTION record_legacy_write();
            CREATE TRIGGER record_write AFTER INSERT OR UPDATE OR DELETE ON bifrost_allocation.work_history
                FOR EACH ROW EXECUTE FUNCTION record_legacy_write();
            """,
            conn);
        await install.ExecuteNonQueryAsync();
        var keyedJobs = Enumerable.Range(0, 96)
            .Select(idx =>
            {
                int keyOrd = idx % 6;
                return new ServerJobStartRequest
                {
                    JobName = "echo-standalone",
                    JobVersion = 1,
                    FairnessKey = $"key-{keyOrd}",
                    OperationKey = $"op-keyed-{idx}",
                    DeploymentId = "dep-keyed",
                    Input = keyOrd,
                };
            })
            .ToArray();
        using (var startResp = await client.PostAsync("/bifrost/v1/jobs:start-batch", JsonContent(keyedJobs)))
        {
            await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Accepted);
        }

        await WaitDispatcherCompletedAsync(dispatcher, 96);
        await using var count = new NpgsqlCommand("SELECT count(*) FROM legacy_writes", conn);
        await Assert.That((long)((await count.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(0);
        await Assert.That(Volatile.Read(ref maxObservedPerKey)).IsLessThanOrEqualTo(4);
        await Assert.That(executor.ReusedSessionExecutionCount).IsGreaterThan(0);
    }

    private static async Task RegisterDeploymentAsync(HttpClient client, string deploymentId, Uri workerBaseUri)
    {
        using var regResp = await client.PostAsync(
            "/bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = deploymentId,
                BaseUri = workerBaseUri,
                StateSchemaVersions = new Dictionary<string, int>(StringComparer.Ordinal) { ["test.flow.state"] = 2 },
            }));
        await Assert.That(regResp.StatusCode).IsEqualTo(HttpStatusCode.Created);
    }

    private static async Task<ServerWorkflowSnapshot> StartAndAttachAsync(HttpClient client, string scope, int schemaVersion)
    {
        using var startResp = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "three-steps",
                WorkflowVersion = 1,
                Scope = scope,
                OperationKey = $"op-{scope}",
                InitialState = MakeFlowEnvelope(1, completedSteps: 0, schemaVersion),
            }));
        await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);
        return await AttachWorkflowAsync(client, scope);
    }

    private static async Task<ServerWorkflowSnapshot> AttachWorkflowAsync(HttpClient client, string scope)
    {
        using var attachResp = await client.GetAsync($"/bifrost/v1/workflows/three-steps/1:attach?scope={Uri.EscapeDataString(scope)}");
        await Assert.That(attachResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var snapshot = JsonSerializer.Deserialize<ServerWorkflowSnapshot>(await attachResp.Content.ReadAsStringAsync(), WireOptions);
        await Assert.That(snapshot).IsNotNull();
        return snapshot!;
    }

    private static int ReadCompletedSteps(StateEnvelopeV1 envelope)
    {
        JsonElement el = envelope.Payload is JsonElement existing
            ? existing
            : JsonSerializer.SerializeToElement(envelope.Payload, WireOptions);
        var state = JsonSerializer.Deserialize<FlowState>(el.GetRawText(), WireOptions) ?? throw new InvalidOperationException("Expected non-null value.");
        return state.CompletedSteps;
    }

    private static StateEnvelopeV1 MakeFlowEnvelope(int runIndex, int completedSteps, int schemaVersion)
    {
        JsonElement payload = JsonSerializer.SerializeToElement(new FlowState(runIndex, completedSteps), WireOptions);
        return new StateEnvelopeV1
        {
            SchemaId = "test.flow.state",
            SchemaVersion = schemaVersion,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };
    }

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

    private static async Task<RunningApp> StartServerHostAsync(string connectionString, Action<BifrostServerOptions>? configure = null)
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
            configure?.Invoke(opts);
        });
        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task WaitDispatcherCompletedAsync(
        Bifrost.Durable.Allocation.PostgresWorkDispatcher dispatcher,
        long target)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        while (dispatcher.CompletedCount < target)
        {
            await Task.Delay(5, cts.Token);
        }
    }

    private static async Task<RunningApp> StartKeyedRelaxedServerHostAsync(string connectionString, int keyConcurrency)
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

        var limits = new Bifrost.Durable.Allocation.AllocationLimits
        {
            Pool = 32,
            PerTenant = 32,
            FairnessKey = new() { Pending = 4096, Concurrency = keyConcurrency },
            RelaxedPriority = new(4, 16),
        };
        var original = builder.Services.Single(d => d.ServiceType == typeof(Bifrost.Durable.Allocation.PostgresWorkDispatcher) && Equals(d.ServiceKey, "default"));
        builder.Services.Remove(original);
        builder.Services.AddKeyedSingleton("default", (provider, _) =>
        {
            ServerWorkflowRuntime? cachedRuntime = null;
            return ServerWorkflowRuntime.CreateCommittedPoolDispatcher(
                provider.GetRequiredService<NpgsqlDataSource>(),
                "default",
                limits,
                (grant, ct) => (cachedRuntime ??= provider.GetRequiredService<ServerWorkflowRuntime>()).ExecuteDispatchedGrantAsync(grant, ct),
                new Bifrost.Durable.Allocation.PostgresWorkDispatcherOptions
                {
                    WorkerCount = 32,
                    PrefetchPerWorker = 1,
                    LeaseDuration = TimeSpan.FromSeconds(30),
                    WakeNotifier = provider.GetRequiredService<Bifrost.Durable.Allocation.IPoolWakeNotifier>(),
                });
        });

        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<RunningApp> StartThreeStepWorkerAsync(
        string deploymentName,
        Uri serverBaseUri,
        bool enableFusedSession,
        bool registerStartDescriptor,
        Action? onWorkflowEvaluatorStart = null,
        Func<HandlerAttemptContext, StepInput, CancellationToken, Task>? customStepHook = null,
        Func<int, CancellationToken, ValueTask<int>>? registerStandaloneEchoJob = null,
        Func<string, CancellationToken, Task>? onStep2ScopeHook = null,
        Action<ListenOptions>? configureListen = null,
        Action<BifrostHandlerSdkOptions>? configureSdk = null)
    {
        string portableJson = BuildPortableServiceJson();
        string deadlineUtc = DateTimeOffset.UtcNow.AddHours(1).ToString("O", CultureInfo.InvariantCulture);

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen =>
            {
                listen.Protocols = HttpProtocols.Http2;
                configureListen?.Invoke(listen);
            });
        });
        builder.Services.AddBifrostHandlerSdk(
            opts =>
            {
                opts.DeploymentName = deploymentName;
                opts.ServerBaseUri = serverBaseUri;
                opts.AutoRegisterDeployment = false;
                opts.HeartbeatInterval = TimeSpan.FromSeconds(5);
                configureSdk?.Invoke(opts);
            },
            registry =>
            {
                registry.AddPortableServiceJson(portableJson);
                registry.AddUpcaster(new FlowStateV1ToV2Upcaster());
                if (registerStartDescriptor)
                {
                    registry.AddWorkflowStartDescriptor(new HandlerWorkflowStartDescriptorV1
                    {
                        WorkflowName = "three-steps",
                        WorkflowVersion = 1,
                        StateSchemaId = "test.flow.state",
                        StateSchemaVersion = 1,
                        EntryNode = "step1",
                        JobName = "wf-step-job",
                        JobVersion = 1,
                        RequestSchemaId = "test.step.req",
                        OperationKey = "step-1",
                        ConstantInput = JsonSerializer.SerializeToElement(new StepInput(1), WireOptions),
                        DefaultDeadlineSeconds = 3600,
                    });
                }

                if (registerStandaloneEchoJob is not null)
                {
                    registry.AddJobHandler<int, int>(
                        "echo-standalone",
                        1,
                        (_, input, ct) => registerStandaloneEchoJob(input, ct));
                }

                registry
                    .AddWorkflowEvaluator("three-steps", 1, "test.flow.state", 2, (item, _) =>
                    {
                        if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                        {
                            onWorkflowEvaluatorStart?.Invoke();
                            return ValueTask.FromResult(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = 0,
                                    NextState = item.CurrentState ?? throw new InvalidOperationException("Expected non-null value."),
                                    NextNode = "step1",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = new StagedDispatchIntentV1
                                    {
                                        JobName = "wf-step-job",
                                        JobVersion = 1,
                                        Request = new StepInput(1),
                                        RequestSchemaId = "test.step.req",
                                        OperationKey = "step-1",
                                        DeadlineUtc = deadlineUtc,
                                    },
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = false,
                        });
                    })
                    .AddJobHandler<StepInput, StepOutput>(
                        "wf-step-job",
                        1,
                        async (ctx, req, ct) =>
                        {
                            if (customStepHook is not null)
                            {
                                await customStepHook(ctx, req, ct);
                            }

                            if (onStep2ScopeHook is not null && req.StepOrdinal == 2 && ctx.ContinuationContext is { } scopeCont)
                            {
                                await onStep2ScopeHook(scopeCont.Scope, ct);
                            }

                            if (ctx.ContinuationContext is { } cont)
                            {
                                JsonElement currentPayload = cont.CurrentState.Payload is JsonElement el
                                    ? el
                                    : JsonSerializer.SerializeToElement(cont.CurrentState.Payload, WireOptions);
                                var current = JsonSerializer.Deserialize<FlowState>(currentPayload.GetRawText(), WireOptions) ?? throw new InvalidOperationException("Expected non-null value.");
                                var nextEnvelope = MakeFlowEnvelope(
                                    current.RunIndex,
                                    current.CompletedSteps + 1,
                                    cont.CurrentState.SchemaVersion);
                                string? nextNode = cont.CurrentNode switch
                                {
                                    "step1" => "step2",
                                    "step2" => "step3",
                                    _ => null,
                                };
                                StagedDispatchIntentV1? nextDispatch = nextNode switch
                                {
                                    "step2" => new StagedDispatchIntentV1
                                    {
                                        JobName = "wf-step-job",
                                        JobVersion = 1,
                                        Request = new StepInput(2),
                                        RequestSchemaId = "test.step.req",
                                        OperationKey = "step-2",
                                        DeadlineUtc = deadlineUtc,
                                    },
                                    "step3" => new StagedDispatchIntentV1
                                    {
                                        JobName = "wf-step-job",
                                        JobVersion = 1,
                                        Request = new StepInput(3),
                                        RequestSchemaId = "test.step.req",
                                        OperationKey = "step-3",
                                        DeadlineUtc = deadlineUtc,
                                    },
                                    _ => null,
                                };
                                ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = cont.ExpectedRunRevision,
                                    NextState = nextEnvelope,
                                    NextNode = nextNode,
                                    LoopIterations = cont.LoopIterations,
                                    NextDispatch = nextDispatch,
                                });
                            }

                            return new StepOutput(req.StepOrdinal);
                        });
            });
        var app = builder.Build();
        if (!enableFusedSession)
        {
            app.Use(StripFusedSessionCapabilityMiddlewareAsync);
        }

        app.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task StripFusedSessionCapabilityMiddlewareAsync(HttpContext http, RequestDelegate next)
    {
        if (!http.Request.Path.Equals("/bifrost/v1/discovery", StringComparison.Ordinal))
        {
            await next(http);
            return;
        }

        Stream original = http.Response.Body;
        using var buffer = new MemoryStream();
        http.Response.Body = buffer;
        await next(http);
        http.Response.Body = original;
        if (http.Response.StatusCode != StatusCodes.Status200OK)
        {
            buffer.Position = 0;
            await buffer.CopyToAsync(original, http.RequestAborted);
            return;
        }

        buffer.Position = 0;
        var manifest = JsonSerializer.Deserialize<HandlerDiscoveryManifestV1>(buffer, WireOptions)
            ?? throw new InvalidOperationException("Expected handler discovery manifest.");
        var stripped = manifest with { Capabilities = null };
        byte[] rewritten = JsonSerializer.SerializeToUtf8Bytes(stripped, WireOptions);
        http.Response.ContentLength = rewritten.Length;
        await original.WriteAsync(rewritten, http.RequestAborted);
    }

    private static string BuildPortableServiceJson() =>
        (ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "test-fused-svc",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 32, 32, 1, 32)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("three-steps", 1),
                    "test.flow.state",
                    "step1",
                    [
                        new NodeDefinition(
                            "step1",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "step2")],
                            Function: new BindingReference("test.step1", ["test.flow.state"], "test.flow.state")),
                        new NodeDefinition(
                            "step2",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "step3")],
                            Function: new BindingReference("test.step2", ["test.flow.state"], "test.flow.state")),
                        new NodeDefinition(
                            "step3",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                            Function: new BindingReference("test.step3", ["test.flow.state"], "test.flow.state")),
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

    private sealed record FlowState(int RunIndex, int CompletedSteps);

    private sealed record StepInput(int StepOrdinal);

    private sealed record StepOutput(int StepOrdinal);

    private sealed class FlowStateV1ToV2Upcaster : IWorkflowStateUpcaster
    {
        public string SchemaId => "test.flow.state";

        public int FromVersion => 1;

        public int ToVersion => 2;

        public JsonElement Upcast(JsonElement priorState) => priorState.Clone();
    }

    private sealed record RunningApp(WebApplication App, Uri BaseUri) : IAsyncDisposable
    {
        private RunningApp? worker;

        /// <summary>The server must close its pooled HTTP/2 sessions before the worker can stop accepting streams.</summary>
        /// <param name="instance">The worker that serves this server's requests.</param>
        /// <returns>The worker for this test.</returns>
        public RunningApp OwnWorker(RunningApp instance) => this.worker = instance;

        public async ValueTask DisposeAsync()
        {
            await using var worker = this.worker;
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
            var (dbName, connectionString, adminConnectionString) = await ServerTemplateDatabase.CreateMigratedAsync(
                baseConnectionString,
                "bifrost_fused");
            return new PrivateDatabase(adminConnectionString, dbName, connectionString);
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
