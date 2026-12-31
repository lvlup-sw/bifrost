// =============================================================================
// <copyright file="ServerRecoveryAndSoakTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Bifrost.Testing;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// End-to-end fault-injection, zombie-lease fencing, and heap/B-tree page-stability soak verification
/// for <c>LevelUp.Bifrost.Server</c> (<c>I-1</c> through <c>I-5</c>, <c>#489</c>).
/// </summary>
[Bifrost.Conventions.LockWaitTimingControl]
public sealed class ServerRecoveryAndSoakTests
{
    /// <summary>
    /// The step lease of the recovery tests. A 350 ms lease expired under CPU load while a step still ran.
    /// The workflow then failed, or a memo ran twice.
    /// </summary>
    private static readonly TimeSpan StepLeaseDuration = TimeSpan.FromSeconds(2);

    /// <summary>
    /// The lease of the restart test. The test expires the lease in SQL, so a short lease adds nothing.
    /// </summary>
    private static readonly TimeSpan RestartLeaseDuration = TimeSpan.FromSeconds(10);

    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
        TypeInfoResolver = new DefaultJsonTypeInfoResolver(),
    };

    /// <summary>
    /// Hold the permit writer after it locks or materializes the carrier but before it can insert the
    /// permit. The first lane snapshot cannot yet see the permit. The carrier transition must see it.
    /// A carrier lease takes its run row and then waits for the intent row of the permit writer in its lock statement. A
    /// kernel lease does not wait: the lane
    /// finds the run busy, sends the item again, and the test continues when it saw that busy result.
    /// </summary>
    [Test]
    [Arguments(false, false, false)]
    [Arguments(true, false, false)]
    [Arguments(false, true, false)]
    [Arguments(true, true, false)]
    [Arguments(true, false, true)]
    public async Task PermitCommittingDuringSuccessQuarantinesInsteadOfAdvancing(bool terminal, bool carrier, bool invalidState)
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        await using var db = await PrivateDatabase.CreateAsync(GetBaseConnectionString()!);
        var entered = new TaskCompletionSource<CapturedLeaseCredentials>(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int nextCalls = 0;
        var state = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 10 }, WireOptions));
        await using var worker = await StartSdkWorkerAsync(
            configureOptions: opts => opts.DeploymentName = "dep-race",
            configureServices: _ => { },
            configureHandlers: (registry, _) => registry
                .AddJobHandler<StepValue, StepValue>("race-first", 1, async (ctx, input, ct) =>
                {
                    entered.SetResult(CaptureCredentials(ctx));
                    await finish.Task.WaitAsync(ct);
                    ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                        NextState = invalidState ? state with { MaxInlineBytes = 1 } : state,
                        NextNode = terminal ? null : "second",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        NextDispatch = terminal ? null : MakeDispatch("race-second", input, "race-op2"),
                    });
                    return input;
                })
                .AddJobHandler<StepValue, StepValue>("race-second", 1, (_, input, _) =>
                {
                    Interlocked.Increment(ref nextCalls);
                    return ValueTask.FromResult(input);
                }));

        await using var server = await StartServerHostAsync(db.ConnectionString, worker.BaseUri, TimeSpan.FromSeconds(30));
        worker.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = server.BaseUri;
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.AdmitThroughAllocatorOnly = carrier;
        runtime.RegisterWorkflowRoute("dep-race", ServerWorkflowRuntime.EmptyGraphDigest, "race", 1);
        using var client = CreateHttp2Client(server.BaseUri, "race-tenant");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        var token = timeout.Token;
        using var start = await client.PostAsync("/bifrost/v1/workflows:start", JsonContent(new ServerWorkflowStartRequest
        {
            WorkflowName = "race",
            Scope = "race-scope",
            DeploymentId = "dep-race",
            InitialState = state,
            PrecomputedStart = new SpeculativeContinuationV1
            {
                ExpectedRunRevision = 0,
                NextState = state,
                NextNode = "first",
                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                NextDispatch = MakeDispatch("race-first", new StepValue(10), "race-op1"),
            },
        }), token);
        await Assert.That(start.StatusCode).IsEqualTo(HttpStatusCode.Created);
        var credentials = await entered.Task.WaitAsync(token);
        await using var observerScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, token);
        var observer = observerScope.Connection;
        await using var blockerScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, token);
        var blocker = blockerScope.Connection;
        await using var tx = await blocker.BeginTransactionAsync(token);
        await using var hold = new NpgsqlCommand("LOCK TABLE bifrost_effects.review_case IN SHARE MODE", blocker, tx);
        await hold.ExecuteNonQueryAsync(token);
        var store = server.App.Services.GetRequiredService<ServerStepStore>();
        var permit = store.AuthorizeEffectAsync(new EffectAuthorizeRequestV1
        {
            ProtocolVersion = "1.0",
            Tenant = credentials.Tenant,
            InvocationId = credentials.InvocationId,
            WorkId = credentials.WorkId,
            EffectScope = credentials.EffectScope,
            LeaseToken = credentials.LeaseToken,
            EffectKey = "race:charge",
            Resource = "race.charges",
            PayloadDigest = ServerStepStore.ComputePrefixedSha256(JsonSerializer.SerializeToElement(10)),
        }, token).AsTask();
        await WaitForBlockedStatementAsync("INSERT INTO bifrost_effects.review_case");
        if (!invalidState)
        {
            finish.SetResult();
            if (carrier)
            {
                await WaitForBlockedStatementAsync("WITH input AS MATERIALIZED");
            }
            else
            {
                await WaitForKernelLaneRetryAsync(token, runtime);
            }
        }

        await FencedCommit.CommitOnceAsync(tx, token);
        await Assert.That((await permit).Response?.Disposition).IsEqualTo(EffectPermitDispositionV1.Granted);

        if (invalidState)
        {
            finish.SetResult();
        }

        using var attached = await client.GetAsync("/bifrost/v1/workflows/race/1:attach?scope=race-scope", token);
        var settled = await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await attached.Content.ReadAsStreamAsync(token), WireOptions, token);
        await Assert.That(settled!.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(Volatile.Read(ref nextCalls)).IsEqualTo(0);
        await using var outcome = new NpgsqlCommand(
            "SELECT outcome_kind FROM bifrost_allocation.intent WHERE work_id = $1", observer);
        PgParamBuilder.For(outcome.Parameters).Uuid(Guid.Parse(credentials.WorkId));
        object? recorded;
        while ((recorded = await outcome.ExecuteScalarAsync(token)) is not short)
        {
            await Task.Delay(10, token);
        }

        await Assert.That((short)recorded).IsEqualTo((short)Bifrost.Durable.Allocation.AllocationOutcomeKind.ReviewRequired);

        async Task WaitForBlockedStatementAsync(string fragment)
        {
            await using var blocked = new NpgsqlCommand(
                """
                SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                    WHERE datname = current_database() AND wait_event_type = 'Lock' AND strpos(query, $1) > 0)
                """, observer);
            PgParamBuilder.For(blocked.Parameters).Text(fragment);
            while (await blocked.ExecuteScalarAsync(token) is not true)
            {
                await Task.Delay(10, token);
            }
        }

        static async ValueTask WaitForKernelLaneRetryAsync(
            CancellationToken token,
            ServerWorkflowRuntime runtime)
        {
            while (runtime.KernelLaneBusyRetryCount == 0)
            {
                await Task.Delay(10, token);
            }
        }
    }

    [Test]
    public async Task ThreeStepKernelLeaseWorkflowSkipsReviewCaseProbesWhileCarrierWorkflowChecksPermits()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        await using var db = await PrivateDatabase.CreateAsync(GetBaseConnectionString()!);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var token = timeout.Token;

        await using var worker = await StartSdkWorkerAsync(
            configureOptions: opts => opts.DeploymentName = "dep-kernel-nocheck",
            configureServices: _ => { },
            configureHandlers: (registry, _) => registry
                .AddJobHandler<StepValue, StepValue>("k-step-1", 1, (ctx, input, _) =>
                {
                    var next = new StepValue(input.Value + 1);
                    ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                        NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(next, WireOptions)),
                        NextNode = "step-2",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        NextDispatch = MakeDispatch("k-step-2", next, "k-op-2"),
                    });
                    return ValueTask.FromResult(next);
                })
                .AddJobHandler<StepValue, StepValue>("k-step-2", 1, (ctx, input, _) =>
                {
                    var next = new StepValue(input.Value + 1);
                    ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                        NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(next, WireOptions)),
                        NextNode = "step-3",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        NextDispatch = MakeDispatch("k-step-3", next, "k-op-3"),
                    });
                    return ValueTask.FromResult(next);
                })
                .AddJobHandler<StepValue, StepValue>("k-step-3", 1, (ctx, input, _) =>
                {
                    var next = new StepValue(input.Value + 1);
                    ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                        NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(next, WireOptions)),
                        NextNode = null,
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        NextDispatch = null,
                    });
                    return ValueTask.FromResult(next);
                }));

        await using var server = await StartServerHostAsync(db.ConnectionString, worker.BaseUri, TimeSpan.FromSeconds(30));
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterWorkflowRoute("dep-kernel-nocheck", ServerWorkflowRuntime.EmptyGraphDigest, "kernel-nocheck", 1);

        await using var observerScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, token);
        var observer = observerScope.Connection;
        await using var blockerScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, token);
        var blocker = blockerScope.Connection;
        await using var lockTx = await blocker.BeginTransactionAsync(token);
        await using (var lockCmd = new NpgsqlCommand("LOCK TABLE bifrost_effects.review_case IN ACCESS EXCLUSIVE MODE", blocker, lockTx))
        {
            await lockCmd.ExecuteNonQueryAsync(token);
        }

        var initState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new StepValue(10), WireOptions));

        await runtime.StartWorkflowAsync("tenant-k", new ServerWorkflowStartRequest
        {
            WorkflowName = "kernel-nocheck",
            Scope = "kernel-run-1",
            DeploymentId = "dep-kernel-nocheck",
            InitialState = initState,
            PrecomputedStart = new SpeculativeContinuationV1
            {
                ExpectedRunRevision = 0,
                NextState = initState,
                NextNode = "step-1",
                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                NextDispatch = MakeDispatch("k-step-1", new StepValue(10), "k-op-1"),
            },
        }, token);

        var kernelSettled = await runtime.AttachWorkflowAsync("tenant-k", "kernel-nocheck", 1, "kernel-run-1", token);
        await Assert.That(kernelSettled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(kernelSettled?.Revision).IsEqualTo(4);

        await using (var checkCmd = new NpgsqlCommand(
            """
            SELECT (SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = 'tenant-k'),
                   (SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = 'tenant-k')
            """,
            observer))
        await using (var reader = await checkCmd.ExecuteReaderAsync(token))
        {
            await Assert.That(await reader.ReadAsync(token)).IsTrue();
            await Assert.That(reader.GetInt64(0)).IsEqualTo(0L);
            await Assert.That(reader.GetInt64(1)).IsEqualTo(0L);
        }

        runtime.AdmitThroughAllocatorOnly = true;
        await runtime.StartWorkflowAsync("tenant-c", new ServerWorkflowStartRequest
        {
            WorkflowName = "kernel-nocheck",
            Scope = "carrier-run-1",
            DeploymentId = "dep-kernel-nocheck",
            InitialState = initState,
            PrecomputedStart = new SpeculativeContinuationV1
            {
                ExpectedRunRevision = 0,
                NextState = initState,
                NextNode = "step-1",
                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                NextDispatch = MakeDispatch("k-step-1", new StepValue(10), "c-op-1"),
            },
        }, token);

        await using (var blocked = new NpgsqlCommand(
            """
            SELECT EXISTS (
                SELECT 1 FROM pg_stat_activity
                WHERE datname = current_database()
                  AND wait_event_type = 'Lock'
                  AND strpos(query, 'bifrost_effects.review_case') > 0)
            """,
            observer))
        {
            while (await blocked.ExecuteScalarAsync(token) is not true)
            {
                await Task.Delay(10, token);
            }
        }

        await FencedCommit.CommitOnceAsync(lockTx, token);

        var carrierSettled = await runtime.AttachWorkflowAsync("tenant-c", "kernel-nocheck", 1, "carrier-run-1", token);
        await Assert.That(carrierSettled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(carrierSettled?.Revision).IsEqualTo(4);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task MidStepStreamAbortReclaimsLeaseHydratesInlineMemoSnapshotAndCompletesWithoutDuplicateSubstepOrForkedCursor(bool carrierLeases) =>
        await RecoverMemoAsync(carrierLeases, disconnect: false);

    /// <summary>Cut the actual server-to-worker HTTP/2 connection after acceptance and the first memo commit.</summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task MidStepTransportLossRecoversOnOriginalScope(bool carrierLeases) =>
        await RecoverMemoAsync(carrierLeases, disconnect: true);

    private static async Task RecoverMemoAsync(bool carrierLeases, bool disconnect)
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var harness = new ServerLeaseFaultHarness();
        var barrier = harness.StopAt(ServerLeaseCheckpoint.AfterMemoWrite, attempt: 1);

        var canceled = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var step2Scopes = new ConcurrentQueue<(string Scope, int Attempt)>();
        int step1Runs = 0;
        int step2MemoExecutions = 0;
        int step2ReplayedMemosOnRetry = 0;
        int step3Runs = 0;

        Uri serverUri = null!;
        await using var workerApp = await StartSdkWorkerAsync(
            configureOptions: opts =>
            {
                opts.DeploymentName = "dep-recovery-memo";
                opts.HeartbeatInterval = TimeSpan.FromMilliseconds(100);
            },
            configureServices: services => services.AddHttpContextAccessor(),
            configureHandlers: (registry, sp) =>
            {
                registry
                    .AddWorkflowEvaluator("three-step-recovery", 1, "recovery.state", 1, (item, _) =>
                    {
                        if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                        {
                            int seed = ToJsonElement(item.CurrentState!.Payload).GetProperty("value").GetInt32();
                            return ValueTask.FromResult(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = 0,
                                    NextState = item.CurrentState,
                                    NextNode = "step-1",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = MakeDispatch("recovery-step-1", new StepValue(seed), "op-s1"),
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                    })
                    .AddJobHandler<StepValue, StepValue>("recovery-step-1", 1, (ctx, input, _) =>
                    {
                        Interlocked.Increment(ref step1Runs);
                        int v1 = input.Value + 10;
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = v1 }, WireOptions)),
                            NextNode = "step-2",
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            NextDispatch = MakeDispatch("recovery-step-2", new StepValue(v1), "op-s2"),
                        });
                        return ValueTask.FromResult(new StepValue(v1));
                    })
                    .AddJobHandler<StepValue, StepValue>("recovery-step-2", 1, async (ctx, input, ct) =>
                    {
                        var httpAccessor = sp().GetRequiredService<IHttpContextAccessor>();
                        int memoVal = await ctx.RunAsync(
                            "llm-draft-substep",
                            _ =>
                            {
                                Interlocked.Increment(ref step2MemoExecutions);
                                return ValueTask.FromResult(input.Value * 2);
                            },
                            schemaId: "recovery.memo",
                            cancellationToken: ct);

                        var creds = CaptureCredentials(ctx);
                        step2Scopes.Enqueue((ctx.ContinuationContext!.Scope, ctx.Attempt));
                        var request = httpAccessor.HttpContext!.RequestAborted;
                        try
                        {
                            await harness.ReachAsync(
                                ServerLeaseCheckpoint.AfterMemoWrite,
                                creds,
                                onInterruptAbort: () => httpAccessor.HttpContext?.Abort(),
                                cancellationToken: ct);
                        }
                        catch (OperationCanceledException) when (ct.IsCancellationRequested)
                        {
                            canceled.TrySetResult(request.IsCancellationRequested);
                            throw;
                        }

                        if (ctx.Attempt > 1)
                        {
                            Interlocked.Exchange(ref step2ReplayedMemosOnRetry, ctx.StepMemoizer.ReplayedMemoCount);
                        }

                        int v2 = memoVal + 3;
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = v2 }, WireOptions)),
                            NextNode = "step-3",
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            NextDispatch = MakeDispatch("recovery-step-3", new StepValue(v2), "op-s3"),
                        });
                        return new StepValue(v2);
                    })
                    .AddJobHandler<StepValue, StepValue>("recovery-step-3", 1, (ctx, input, _) =>
                    {
                        Interlocked.Increment(ref step3Runs);
                        int v3 = input.Value + 7;
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = v3 }, WireOptions)),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        });
                        return ValueTask.FromResult(new StepValue(v3));
                    });
            });

        await using var link = disconnect ? new LoopbackWorkerLink(workerApp.BaseUri) : null;
        await using var serverApp = await StartServerHostAsync(db.ConnectionString, link?.Address ?? workerApp.BaseUri);
        serverUri = serverApp.BaseUri;
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverUri;

        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        runtime.AdmitThroughAllocatorOnly = carrierLeases;
        runtime.RegisterWorkflowRoute("dep-recovery-memo", new string('1', 64), "three-step-recovery", 1);

        using var client = CreateHttp2Client(serverApp.BaseUri, "tenant-r5");
        using var startResp = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "three-step-recovery",
                WorkflowVersion = 1,
                Scope = "run-midstep-kill-1",
                DeploymentId = "dep-recovery-memo",
                InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 5 }, WireOptions)),
            }));
        await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var parked = await barrier.Reached.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(parked.Attempt).IsEqualTo(1);
        Console.WriteLine($"accepted=201 checkpoint=AfterMemoWrite carrier={carrierLeases} physical={disconnect} utc={DateTimeOffset.UtcNow:O}");
        int previousConnections = link?.Connections ?? 0;
        var recovery = Stopwatch.StartNew();
        if (link is not null)
        {
            int cut = link.Disconnect();
            await Assert.That(cut).IsGreaterThan(0);
            await Assert.That(await canceled.Task.WaitAsync(TimeSpan.FromSeconds(10))).IsTrue();
            Console.WriteLine($"closed={cut} request_aborted=true worker_canceled=true reconnect={DateTimeOffset.UtcNow:O}");
            link.Restore();
        }
        else
        {
            barrier.Interrupt();
        }

        using var attachResp = await client.GetAsync("/bifrost/v1/workflows/three-step-recovery/1:attach?scope=run-midstep-kill-1");
        await Assert.That(attachResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var settled = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await attachResp.Content.ReadAsStreamAsync(),
            WireOptions))!;

        await Assert.That(recovery.Elapsed).IsLessThan(TimeSpan.FromSeconds(30));
        await Assert.That(settled.Scope).IsEqualTo("run-midstep-kill-1");
        await Assert.That(step2Scopes.Select(static point => point.Attempt).SequenceEqual([1, 2])).IsTrue();
        await Assert.That(step2Scopes.All(static point => point.Scope == "run-midstep-kill-1")).IsTrue();
        if (link is not null)
        {
            await Assert.That(link.Connections).IsGreaterThan(previousConnections);
        }

        await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(settled.Revision).IsEqualTo(4);
        await Assert.That(ToJsonElement(settled.State.Payload).GetProperty("value").GetInt32()).IsEqualTo((((5 + 10) * 2) + 3) + 7);
        await Assert.That(step1Runs).IsEqualTo(1);
        await Assert.That(step2MemoExecutions).IsEqualTo(1);
        await Assert.That(step2ReplayedMemosOnRetry).IsEqualTo(1);
        await Assert.That(step3Runs).IsEqualTo(1);

        string[] visited = await ReadVisitedNodesAsync(db.ConnectionString, "tenant-r5", "three-step-recovery", 1, "run-midstep-kill-1");
        Console.WriteLine($"recovery_ms={recovery.Elapsed.TotalMilliseconds:F1} connections={link?.Connections} scope={settled.Scope} run={settled.RunId} revision={settled.Revision} value=40 memo={step2MemoExecutions} replays={step2ReplayedMemosOnRetry} history={string.Join(',', visited)}");
        await Assert.That(visited.SequenceEqual(["step-1", "step-2", "step-3"])).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task StreamKillBetweenEffectPermitAndObservationQuarantinesWorkflowInReviewRequiredWithZeroDuplicateExternalCalls(bool carrierLeases)
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var harness = new ServerLeaseFaultHarness();
        var barrier = harness.StopAt(ServerLeaseCheckpoint.AfterEffectPermit, attempt: 1);
        int externalChargeAttempts = 0;

        await using var workerApp = await StartSdkWorkerAsync(
            configureOptions: opts => opts.DeploymentName = "dep-effect-kill",
            configureServices: services => services.AddHttpContextAccessor(),
            configureHandlers: (registry, sp) =>
            {
                registry
                    .AddWorkflowEvaluator("effect-kill-flow", 1, "recovery.state", 1, (item, _) =>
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
                                    NextNode = "charge-node",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = MakeDispatch("charge-with-stream-abort", new StepValue(250), "op-charge-1"),
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                    })
                    .AddJobHandler<StepValue, StepValue>("charge-with-stream-abort", 1, async (ctx, input, ct) =>
                    {
                        var httpAccessor = sp().GetRequiredService<IHttpContextAccessor>();
                        return await ctx.ExecuteExternalEffectAsync<StepValue>(
                            "stripe:charge:midkill",
                            "stripe.charges",
                            input,
                            async effectCt =>
                            {
                                Interlocked.Increment(ref externalChargeAttempts);
                                await harness.ReachAsync(
                                    ServerLeaseCheckpoint.AfterEffectPermit,
                                    CaptureCredentials(ctx),
                                    onInterruptAbort: () => httpAccessor.HttpContext?.Abort(),
                                    cancellationToken: effectCt);
                                return new StepValue(input.Value);
                            },
                            ct);
                    });
            });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverApp.BaseUri;

        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        runtime.AdmitThroughAllocatorOnly = carrierLeases;
        runtime.RegisterWorkflowRoute("dep-effect-kill", new string('2', 64), "effect-kill-flow", 1);

        using var client = CreateHttp2Client(serverApp.BaseUri, "tenant-i4");
        var startResp = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "effect-kill-flow",
                WorkflowVersion = 1,
                Scope = "charge-kill-1",
                DeploymentId = "dep-effect-kill",
                InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 250 }, WireOptions)),
            }));
        await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var parked = await barrier.Reached.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(parked.Attempt).IsEqualTo(1);
        barrier.Interrupt();

        var attachResp = await client.GetAsync("/bifrost/v1/workflows/effect-kill-flow/1:attach?scope=charge-kill-1");
        await Assert.That(attachResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var settled = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await attachResp.Content.ReadAsStreamAsync(),
            WireOptions))!;

        await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(externalChargeAttempts).IsEqualTo(1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [RecoveryCase(RecoveryCases.StaleCallback, CountHost.Server)]
    public async Task DelayedZombieLeaseCallbacksFailClosedWithConflictAcrossMemosEffectsAndAwakeablesAfterLeaseRotation(bool carrierLeases)
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var harness = new ServerLeaseFaultHarness();
        var barrier = harness.StopAt(ServerLeaseCheckpoint.BeforeMemoWrite, attempt: 1);

        await using var workerApp = await StartSdkWorkerAsync(
            configureOptions: opts => opts.DeploymentName = "dep-zombie",
            configureServices: services => services.AddHttpContextAccessor(),
            configureHandlers: (registry, sp) =>
            {
                registry
                    .AddWorkflowEvaluator("zombie-fence-flow", 1, "recovery.state", 1, (item, _) =>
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
                                    NextNode = "fenced-step",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = MakeDispatch("fenced-step-job", new StepValue(12), "op-zombie-1"),
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                    })
                    .AddJobHandler<StepValue, StepValue>("fenced-step-job", 1, async (ctx, input, ct) =>
                    {
                        var httpAccessor = sp().GetRequiredService<IHttpContextAccessor>();
                        await harness.ReachAsync(
                            ServerLeaseCheckpoint.BeforeMemoWrite,
                            CaptureCredentials(ctx),
                            onInterruptAbort: () => httpAccessor.HttpContext?.Abort(),
                            cancellationToken: ct);

                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = input.Value + 1 }, WireOptions)),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        });
                        return new StepValue(input.Value + 1);
                    });
            });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverApp.BaseUri;

        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();

        runtime.AdmitThroughAllocatorOnly = carrierLeases;
        runtime.RegisterWorkflowRoute("dep-zombie", new string('3', 64), "zombie-fence-flow", 1);

        using var client = CreateHttp2Client(serverApp.BaseUri, "tenant-i1");
        var startResp = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "zombie-fence-flow",
                WorkflowVersion = 1,
                Scope = "zombie-run-1",
                DeploymentId = "dep-zombie",
                InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 12 }, WireOptions)),
            }));
        await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        var attemptOnePoint = await barrier.Reached.WaitAsync(TimeSpan.FromSeconds(10));
        var zombie = attemptOnePoint.Credentials;
        barrier.Interrupt();

        var settledResp = await client.GetAsync("/bifrost/v1/workflows/zombie-fence-flow/1:attach?scope=zombie-run-1");
        var settled = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await settledResp.Content.ReadAsStreamAsync(),
            WireOptions))!;
        await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);

        var memoResp = await client.PostAsync(
            "/bifrost/v1/memos:write",
            JsonContent(new ServerMemoWriteRequest
            {
                Tenant = zombie.Tenant,
                InvocationId = Guid.Parse(zombie.InvocationId),
                WorkId = Guid.Parse(zombie.WorkId),
                EffectScope = zombie.EffectScope,
                LeaseToken = zombie.LeaseToken,
                StepKey = "zombie-memo",
                SchemaId = "zombie.schema",
                Value = new { corrupted = true },
            }));
        await Assert.That(memoResp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        JsonElement zombiePayload = JsonSerializer.SerializeToElement(new { amount = 999 }, WireOptions);
        var authResp = await client.PostAsync(
            "/bifrost/v1/effects:authorize",
            JsonContent(new EffectAuthorizeRequestV1
            {
                ProtocolVersion = "1.0",
                Tenant = zombie.Tenant,
                InvocationId = zombie.InvocationId,
                WorkId = zombie.WorkId,
                EffectScope = zombie.EffectScope,
                LeaseToken = zombie.LeaseToken,
                EffectKey = "zombie:charge",
                Resource = "stripe.charges",
                PayloadDigest = ServerStepStore.ComputePrefixedSha256(zombiePayload),
            }));
        await Assert.That(authResp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        var obsResp = await client.PostAsync(
            "/bifrost/v1/effects:observe",
            JsonContent(new EffectObserveRequestV1
            {
                ProtocolVersion = "1.0",
                Tenant = zombie.Tenant,
                InvocationId = zombie.InvocationId,
                WorkId = zombie.WorkId,
                EffectScope = zombie.EffectScope,
                LeaseToken = zombie.LeaseToken,
                PermitId = Guid.NewGuid().ToString("N"),
                EffectKey = "zombie:charge",
                Outcome = EffectObservationDispositionV1.Applied,
                Observation = new { forged = true },
            }));
        await Assert.That(obsResp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        var awakeResp = await client.PostAsync(
            "/bifrost/v1/awakeables:create",
            JsonContent(new ServerAwakeableCreateRequest
            {
                Tenant = zombie.Tenant,
                WorkflowName = "zombie-fence-flow",
                WorkflowVersion = 1,
                Scope = zombie.Scope,
                EffectScope = zombie.EffectScope,
                LeaseToken = zombie.LeaseToken,
                SignalName = "zombie-signal",
            }));
        await Assert.That(awakeResp.StatusCode).IsEqualTo(HttpStatusCode.Conflict);

        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
        var conn = connScope.Connection;
        await using var verifyCmd = new NpgsqlCommand(
            """
            SELECT
                (SELECT count(*) FROM bifrost_effects.attempt_step_memo WHERE tenant = $1 AND step_key = 'zombie-memo'),
                (SELECT count(*) FROM bifrost_effects.review_case WHERE tenant = $1 AND item_key = 'zombie:charge'),
                (SELECT count(*) FROM bifrost_server.workflow_signal WHERE tenant = $1 AND scope = $2)
            """,
            conn);
        PgParamBuilder.For(verifyCmd.Parameters)
            .Text(zombie.Tenant)
            .Text(zombie.Scope);
        await using var reader = await verifyCmd.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(1)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(2)).IsEqualTo(0L);
    }

    /// <summary>Measure a separate recovery window on the same connections after turning off the fault injection.</summary>
    [Test]
    public async Task ContinuousWorkflowSoakSustainsZeroForkedCursorsZeroLostStepsAndFlatHeapAndBTreePageCounts()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        TimeSpan totalDuration = ResolveSoakDuration();
        int jitter = int.Parse(Environment.GetEnvironmentVariable("BIFROST_SOAK_JITTER_MS") ?? "0", CultureInfo.InvariantCulture);
        string? evidence = Environment.GetEnvironmentVariable("BIFROST_SOAK_EVIDENCE");
        await using var receiptDb = await PrivateDatabase.CreateAsync(
            Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? baseConn);
        await using var journal = BifrostNpgsqlDataSourceDefaults.CreatePooled(receiptDb.ConnectionString);
        await using var create = journal.CreateCommand("CREATE TABLE receiver(scope text NOT NULL, effect text NOT NULL, observed timestamptz DEFAULT clock_timestamp()); CREATE INDEX ON receiver(scope)");
        await create.ExecuteNonQueryAsync();
        var windowRuns = new ConcurrentDictionary<string, SoakAck>(StringComparer.Ordinal);
        var latencies = new List<double>();
        const int minWindows = 6;
        const int concurrency = 12;
        const int runsPerWorkerPerWindow = 3;

        await using var workerApp = await StartSdkWorkerAsync(
            configureOptions: opts => opts.DeploymentName = "dep-soak",
            configureServices: null,
            configureHandlers: (registry, _) =>
            {
                registry
                    .AddWorkflowEvaluator("soak-three-step", 1, "soak.state", 1, (item, _) =>
                    {
                        if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                        {
                            int seed = ToJsonElement(item.CurrentState!.Payload).GetProperty("count").GetInt32();
                            return ValueTask.FromResult(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = 0,
                                    NextState = item.CurrentState,
                                    NextNode = "step-1",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = MakeDispatch("soak-step-1", new StepValue(seed), "op-soak-1"),
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                    })
                    .AddJobHandler<StepValue, StepValue>("soak-step-1", 1, (ctx, input, _) =>
                    {
                        int next = input.Value + 1;
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeSoakEnvelope(next),
                            NextNode = "step-2",
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            NextDispatch = MakeDispatch("soak-step-2", new StepValue(next), "op-soak-2"),
                        });
                        return ValueTask.FromResult(new StepValue(next));
                    })
                    .AddJobHandler<StepValue, StepValue>("soak-step-2", 1, async (ctx, input, token) =>
                    {
                        await using var receipt = journal.CreateCommand("INSERT INTO receiver(scope, effect) VALUES ($1, $2)");
                        PgParamBuilder.For(receipt.Parameters).Text(ctx.ContinuationContext!.Scope).Text(ctx.EffectScope);
                        await receipt.ExecuteNonQueryAsync(token);
                        int next = input.Value + 1;
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeSoakEnvelope(next),
                            NextNode = "step-3",
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            NextDispatch = MakeDispatch("soak-step-3", new StepValue(next), "op-soak-3"),
                        });
                        return new StepValue(next);
                    })
                    .AddJobHandler<StepValue, StepValue>("soak-step-3", 1, (ctx, input, _) =>
                    {
                        int next = input.Value + 1;
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeSoakEnvelope(next),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        });
                        return ValueTask.FromResult(new StepValue(next));
                    });
            });

        await using var link = new LoopbackWorkerLink(workerApp.BaseUri, jitter);
        await using var serverApp = await StartServerHostAsync(db.ConnectionString, link.Address);
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverApp.BaseUri;

        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterWorkflowRoute("dep-soak", new string('4', 64), "soak-three-step", 1);

        long totalCompletedRuns = 0;
        long runCounter = 0;
        var heapPagesByWindow = new List<long>();
        var btreePagesByWindow = new List<long>();
        var began = DateTimeOffset.UtcNow;
        var overallSw = Stopwatch.StartNew();
        await WriteSoakEvidenceAsync(evidence, new { Event = "start", Utc = began, JitterMs = jitter, Seed = 752, Concurrency = concurrency, RunsPerWorker = runsPerWorkerPerWindow, TargetSeconds = totalDuration.TotalSeconds });

        int window = 0;
        for (; window < minWindows || overallSw.Elapsed < totalDuration; window++)
        {
            await CompleteWindowAsync(window);
        }

        link.StopDelaying();
        long loaded = runCounter;
        double loadedSeconds = overallSw.Elapsed.TotalSeconds;
        await WriteSoakEvidenceAsync(evidence, new
        {
            Event = "load-ended",
            Utc = DateTimeOffset.UtcNow,
            Loaded = loaded,
            ElapsedSeconds = loadedSeconds,
            link.DelayedBuffers,
            link.Connections,
        });
        var recovery = Stopwatch.StartNew();
        await CompleteWindowAsync(window);
        await WriteSoakEvidenceAsync(evidence, new
        {
            Event = "recovered",
            Utc = DateTimeOffset.UtcNow,
            ElapsedMs = recovery.Elapsed.TotalMilliseconds,
            Completed = runCounter - loaded,
            Window = window,
            link.DelayedBuffers,
        });

        async Task CompleteWindowAsync(int index)
        {
            long[] counts = await RunWindowAsync(index);
            totalCompletedRuns += counts.Sum();

            var rows = windowRuns.Values.OrderBy(static ack => ack.Scope, StringComparer.Ordinal).ToArray();
            await WriteSoakEvidenceAsync(evidence, new { Event = "acknowledged", Window = index, Rows = rows, Utc = DateTimeOffset.UtcNow });
            await Assert.That(rows.Length).IsEqualTo(concurrency * runsPerWorkerPerWindow);
            var (receipts, histories) = await ReconcileSoakWindowAsync(db.ConnectionString, journal, rows);
            await WriteSoakEvidenceAsync(evidence, new { Event = "reconciled", Window = index, Receipts = receipts, Histories = histories, Held = 0, Utc = DateTimeOffset.UtcNow });
            latencies.AddRange(rows.Select(static row => row.ElapsedMs));
            windowRuns.Clear();
            var (heapPages, btreePages) = await PrunePriorWindowAndMeasurePagesAsync(db.ConnectionString, "tenant-soak");
            heapPagesByWindow.Add(heapPages);
            btreePagesByWindow.Add(btreePages);
        }

        await Assert.That(totalCompletedRuns).IsGreaterThanOrEqualTo(concurrency * minWindows * runsPerWorkerPerWindow);
        await Assert.That(totalCompletedRuns).IsEqualTo(runCounter);
        await using var final = journal.CreateCommand("SELECT count(*), count(DISTINCT scope), count(DISTINCT effect) FROM receiver");
        await using var totals = await final.ExecuteReaderAsync();
        await Assert.That(await totals.ReadAsync()).IsTrue();
        await Assert.That(totals.GetInt64(0)).IsEqualTo(runCounter);
        await Assert.That(totals.GetInt64(1)).IsEqualTo(runCounter);
        await Assert.That(totals.GetInt64(2)).IsEqualTo(runCounter);
        if (jitter > 0)
        {
            await Assert.That(link.DelayedBuffers).IsGreaterThan(0L);
        }

        latencies.Sort();
        double seconds = overallSw.Elapsed.TotalSeconds;
        await WriteSoakEvidenceAsync(evidence, new
        {
            Event = "drained",
            Utc = DateTimeOffset.UtcNow,
            ElapsedSeconds = seconds,
            Submitted = runCounter,
            Acknowledged = latencies.Count,
            Completed = totalCompletedRuns,
            Actions = totals.GetInt64(0),
            Throughput = runCounter / seconds,
            LoadThroughput = loaded / loadedSeconds,
            P95Ms = latencies[(int)Math.Ceiling(0.95 * latencies.Count) - 1],
            P99Ms = latencies[(int)Math.Ceiling(0.99 * latencies.Count) - 1],
            MaxMs = latencies[^1],
            link.DelayedBuffers,
        });

        await serverApp.DisposeAsync();
        await workerApp.DisposeAsync();
        var (settledHeap, settledBtree) = await PrunePriorWindowAndMeasurePagesAsync(db.ConnectionString, "tenant-soak");
        heapPagesByWindow.Add(settledHeap);
        btreePagesByWindow.Add(settledBtree);

        long warmupHeapCeiling = Math.Max(heapPagesByWindow[1], heapPagesByWindow[2]);
        long warmupBtreeCeiling = Math.Max(btreePagesByWindow[1], btreePagesByWindow[2]);
        long finalHeap = heapPagesByWindow[^1];
        long finalBtree = btreePagesByWindow[^1];

        long allowedHeapMax = Math.Max(warmupHeapCeiling + 24, (long)Math.Ceiling(warmupHeapCeiling * 1.25));
        long allowedBtreeMax = Math.Max(warmupBtreeCeiling + 24, (long)Math.Ceiling(warmupBtreeCeiling * 1.25));

        await WriteSoakEvidenceAsync(evidence, new
        {
            Event = "pages",
            Utc = DateTimeOffset.UtcNow,
            Heap = heapPagesByWindow,
            Btree = btreePagesByWindow,
            HeapLimit = allowedHeapMax,
            BtreeLimit = allowedBtreeMax,
        });
        await Assert.That(finalHeap).IsLessThanOrEqualTo(allowedHeapMax).Because($"heap pages by window: {string.Join(',', heapPagesByWindow)}");
        await Assert.That(finalBtree).IsLessThanOrEqualTo(allowedBtreeMax).Because($"index pages by window: {string.Join(',', btreePagesByWindow)}");

        Task<long[]> RunWindowAsync(int currentWindow)
        {
            var workers = new Task<long>[concurrency];
            for (int w = 0; w < concurrency; w++)
            {
                workers[w] = Task.Run(() => CompleteWorkerAsync(currentWindow));
            }

            return Task.WhenAll(workers);
        }

        async Task<long> CompleteWorkerAsync(int currentWindow)
        {
            long localCompleted = 0;
            for (int iter = 0; iter < runsPerWorkerPerWindow; iter++)
            {
                long seq = Interlocked.Increment(ref runCounter);
                string scope = string.Create(CultureInfo.InvariantCulture, $"soak-w{currentWindow}-r{seq}");
                var sent = DateTimeOffset.UtcNow;
                long submitted = Stopwatch.GetTimestamp();
                var ack = await runtime.StartWorkflowAsync(
                    "tenant-soak",
                    new ServerWorkflowStartRequest
                    {
                        WorkflowName = "soak-three-step",
                        WorkflowVersion = 1,
                        Scope = scope,
                        DeploymentId = "dep-soak",
                        InitialState = MakeSoakEnvelope(0),
                    });

                var settled = await runtime.AttachWorkflowAsync("tenant-soak", "soak-three-step", 1, scope);
                if (ack.Scope != scope || ack.RunId == Guid.Empty || settled is null || settled.RunId != ack.RunId || settled.Scope != scope ||
                    settled.Status != ServerWorkflowRunStatus.Succeeded ||
                    settled.Revision != 4 ||
                    ToJsonElement(settled.State.Payload).GetProperty("count").GetInt32() != 3)
                {
                    throw new InvalidOperationException($"Soak workflow '{scope}' settled with unexpected cursor state.");
                }

                if (!windowRuns.TryAdd(scope, new SoakAck(scope, ack.RunId, sent, Stopwatch.GetElapsedTime(submitted).TotalMilliseconds)))
                {
                    throw new InvalidOperationException($"Duplicate acknowledgement for {scope}");
                }

                localCompleted++;
            }

            return localCompleted;
        }
    }

    /// <summary>
    /// A pool with room for one run holds a step of one run, and a second start is queued. The host stops. A fresh host with
    /// empty queues takes back the expired lease of the held run, finishes it, and claims and finishes the queued start from
    /// its queue row.
    /// </summary>
    /// <remarks>
    /// Before the fresh host starts, no run is finished and both queue rows are in the store, so only the fresh host can
    /// finish them. A third queued start has its queue row removed. The server still finds that run with its scan of runs
    /// that no lease or row admits, which is its second discovery of a start, and finishes it too. That differs from the
    /// embedded host, whose case shows that a start without its row is not found.
    /// </remarks>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [RecoveryCase("Queued", CountHost.Server)]
    public async Task AFreshServerHostClaimsAQueuedStartThatItsStoppedHostLeft()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        await using var db = await PrivateDatabase.CreateAsync(GetBaseConnectionString()!);
        const string tenant = "tenant-queued-restart";
        var holding = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int held = 0;
        await using var workerApp = await StartSdkWorkerAsync(
            opts => opts.DeploymentName = "queued-restart-worker",
            null,
            (registry, _) => registry.AddJobHandler<StepValue, StepValue>("qr-step", 1, async (ctx, input, ct) =>
            {
                if (string.Equals(ctx.ContinuationContext?.Scope, "hold", StringComparison.Ordinal) && Interlocked.Exchange(ref held, 1) == 0)
                {
                    holding.TrySetResult();
                    await release.Task.WaitAsync(ct);
                }

                ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                {
                    ExpectedRunRevision = ctx.ContinuationContext?.ExpectedRunRevision ?? 1,
                    NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = input.Value + 1 }, WireOptions)),
                    NextNode = null,
                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                });
                return new StepValue(input.Value + 1);
            }));

        var hostOne = await StartServerHostWithPoolCapacityAsync(db.ConnectionString, workerApp.BaseUri, 1, TimeSpan.FromMinutes(1));
        try
        {
            workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = hostOne.BaseUri;
            var runtimeOne = Prepare(hostOne);
            await StartAsync(runtimeOne, "hold");
            await holding.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await StartAsync(runtimeOne, "queued");
            await StartAsync(runtimeOne, "control");
            await Assert.That(await ScalarAsync("SELECT count(*)::int FROM bifrost_server.workflow_queue WHERE tenant = $1 AND queue_kind = 0")).IsEqualTo(2);

            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(hostOne.App, ShutdownMode.SimulatedCrash);

            await Assert.That(await ScalarAsync("SELECT count(*)::int FROM bifrost_server.workflow_run WHERE tenant = $1 AND status = 'Succeeded'")).IsEqualTo(0);
            await Assert.That(await ScalarAsync("DELETE FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = 'control' AND queue_kind = 0 RETURNING 1")).IsEqualTo(1);
            await ScalarAsync("UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = $1 AND lease_id IS NOT NULL RETURNING 1");
            release.TrySetResult();

            await using var hostTwo = await StartServerHostWithPoolCapacityAsync(db.ConnectionString, workerApp.BaseUri, 1, TimeSpan.FromMinutes(1));
            workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = hostTwo.BaseUri;
            var runtimeTwo = Prepare(hostTwo);
            foreach (string scope in new[] { "hold", "queued", "control" })
            {
                var settled = await runtimeTwo.AttachWorkflowAsync(tenant, "qr-flow", 1, scope).AsTask().WaitAsync(TimeSpan.FromSeconds(30));
                await Assert.That(settled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            }

            await Assert.That(await ScalarAsync("SELECT count(*)::int FROM bifrost_server.workflow_queue WHERE tenant = $1")).IsEqualTo(0);
        }
        finally
        {
            release.TrySetResult();
            await hostOne.DisposeAsync();
        }

        ServerWorkflowRuntime Prepare(RunningApp host)
        {
            var runtime = host.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            runtime.QueueDeniedStarts = true;
            runtime.RegisterKernelPool(
                "default",
                new WorkflowPendingLimits { Pool = 131_072, PerTenant = 131_072 },
                new AllocationLimits { Pool = 1, PerTenant = 1, FirstInFirstOut = true });
            runtime.RegisterWorkflowRoute("dep-qr", ServerWorkflowRuntime.EmptyGraphDigest, "qr-flow", 1);
            return runtime;
        }

        Task StartAsync(ServerWorkflowRuntime runtime, string scope)
        {
            var initial = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 0 }, WireOptions));
            return runtime.StartWorkflowAsync(
                tenant,
                new ServerWorkflowStartRequest
                {
                    WorkflowName = "qr-flow",
                    WorkflowVersion = 1,
                    Scope = scope,
                    DeploymentId = "dep-qr",
                    InitialState = initial,
                    PrecomputedStart = new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = 0,
                        NextState = initial,
                        NextNode = "step1",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        NextDispatch = new StagedDispatchIntentV1
                        {
                            JobName = "qr-step",
                            JobVersion = 1,
                            Request = new StepValue(0),
                            RequestSchemaId = "q.req",
                            OperationKey = "step1",
                            DeadlineUtc = DateTimeOffset.UtcNow.AddHours(1).ToString("O", CultureInfo.InvariantCulture),
                        },
                    },
                }).AsTask();
        }

        async Task<int> ScalarAsync(string sql)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
            var connection = connectionScope.Connection;
            await using var command = new NpgsqlCommand(sql, connection);
            PgParamBuilder.For(command.Parameters).Text(tenant);
            return Convert.ToInt32(await command.ExecuteScalarAsync() ?? 0, CultureInfo.InvariantCulture);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [RecoveryCase("Executing", CountHost.Server)]
    [RecoveryCase("CarrierWork", CountHost.Server)]
    public async Task ExpiredInFlightWorkflowLeaseRecoversAcrossServerRestartWithInlineMemoReplay(bool carrierLeases)
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var harness = new ServerLeaseFaultHarness();
        int step1Runs = 0;
        int step2MemoRuns = 0;

        await using var workerApp = await StartSdkWorkerAsync(
            configureOptions: opts =>
            {
                opts.DeploymentName = "dep-restart-rec";
                opts.HeartbeatInterval = TimeSpan.FromMilliseconds(80);
            },
            configureServices: null,
            configureHandlers: (registry, _) =>
            {
                registry
                    .AddWorkflowEvaluator("restart-rec-flow", 1, "recovery.state", 1, (item, _) =>
                    {
                        if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                        {
                            int seed = ToJsonElement(item.CurrentState!.Payload).GetProperty("value").GetInt32();
                            return ValueTask.FromResult(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = 0,
                                    NextState = item.CurrentState,
                                    NextNode = "step-1",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = MakeDispatch("restart-step-1", new StepValue(seed), "op-rs1"),
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                    })
                    .AddJobHandler<StepValue, StepValue>("restart-step-1", 1, (ctx, input, _) =>
                    {
                        Interlocked.Increment(ref step1Runs);
                        int next = input.Value + 5;
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = next }, WireOptions)),
                            NextNode = "step-2",
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            NextDispatch = MakeDispatch("restart-step-2", new StepValue(next), "op-rs2"),
                        });
                        return ValueTask.FromResult(new StepValue(next));
                    })
                    .AddJobHandler<StepValue, StepValue>("restart-step-2", 1, async (ctx, input, ct) =>
                    {
                        int memo = await ctx.RunAsync(
                            "step2-memo",
                            _ =>
                            {
                                Interlocked.Increment(ref step2MemoRuns);
                                return ValueTask.FromResult(input.Value * 3);
                            },
                            schemaId: "recovery.memo",
                            cancellationToken: ct);
                        await harness.ReachAsync(ServerLeaseCheckpoint.AfterMemoWrite, CaptureCredentials(ctx), cancellationToken: ct);
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = memo }, WireOptions)),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        });
                        return new StepValue(memo);
                    });
            });

        var barrier = harness.StopAt(ServerLeaseCheckpoint.AfterMemoWrite, attempt: 1);
        var serverOne = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, RestartLeaseDuration);
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverOne.BaseUri;
        var runtimeOne = serverOne.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtimeOne.AdmitThroughAllocatorOnly = carrierLeases;
        runtimeOne.RegisterWorkflowRoute("dep-restart-rec", new string('7', 64), "restart-rec-flow", 1);

        await runtimeOne.StartWorkflowAsync(
            "tenant-restart",
            new ServerWorkflowStartRequest
            {
                WorkflowName = "restart-rec-flow",
                WorkflowVersion = 1,
                Scope = "orphan-run-1",
                DeploymentId = "dep-restart-rec",
                InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 20 }, WireOptions)),
            });

        await barrier.Reached.WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(step2MemoRuns).IsEqualTo(1);

        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(serverOne.App, ShutdownMode.SimulatedCrash);

        await using (var forceExpireConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var forceExpireConn = forceExpireConnScope.Connection;

            await using (var formCmd = new NpgsqlCommand(
                """
                SELECT (SELECT count(*)::int FROM bifrost_server.workflow_slot WHERE tenant = 'tenant-restart'),
                       (SELECT count(*)::int FROM bifrost_allocation.intent WHERE tenant = 'tenant-restart' AND outcome_kind IS NULL AND lease_id IS NOT NULL)
                """,
                forceExpireConn))
            await using (var form = await formCmd.ExecuteReaderAsync())
            {
                await Assert.That(await form.ReadAsync()).IsTrue();
                await Assert.That(form.GetInt32(0)).IsEqualTo(carrierLeases ? 0 : 1).Because("a kernel lease is on the run row and has one slot row");
                await Assert.That(form.GetInt32(1)).IsEqualTo(carrierLeases ? 1 : 0).Because("a carrier lease is an intent row; a run holds one form only");
            }

            await using var expireCmd = new NpgsqlCommand(
                """
                UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = 'tenant-restart' AND outcome_kind IS NULL;
                UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = 'tenant-restart' AND lease_id IS NOT NULL;
                """,
                forceExpireConn);
            await expireCmd.ExecuteNonQueryAsync();
        }

        await using var serverTwo = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, RestartLeaseDuration);
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverTwo.BaseUri;
        var runtimeTwo = serverTwo.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtimeTwo.AdmitThroughAllocatorOnly = carrierLeases;
        runtimeTwo.RegisterWorkflowRoute("dep-restart-rec", new string('7', 64), "restart-rec-flow", 1);

        var recovered = await runtimeTwo.AttachWorkflowAsync("tenant-restart", "restart-rec-flow", 1, "orphan-run-1")
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(recovered).IsNotNull();
        await Assert.That(recovered!.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(recovered.Revision).IsEqualTo(3);
        await Assert.That(ToJsonElement(recovered.State.Payload).GetProperty("value").GetInt32()).IsEqualTo((20 + 5) * 3);
        await Assert.That(step1Runs).IsEqualTo(1);
        await Assert.That(step2MemoRuns).IsEqualTo(1);

        barrier.Interrupt();
        await serverOne.DisposeAsync();

        await using var finalConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
        var finalConn = finalConnScope.Connection;
        await using var finalCmd = new NpgsqlCommand(
            """
            SELECT (SELECT count(*)::int FROM bifrost_server.workflow_slot),
                   (SELECT count(*)::int FROM bifrost_server.workflow_run WHERE lease_id IS NOT NULL OR lease_expires_at IS NOT NULL),
                   coalesce((SELECT sum(active_count) FROM bifrost_allocation.pool), 0)::int,
                   (SELECT revision FROM bifrost_server.workflow_run WHERE tenant = 'tenant-restart' AND scope = 'orphan-run-1'),
                   (SELECT status FROM bifrost_server.workflow_run WHERE tenant = 'tenant-restart' AND scope = 'orphan-run-1')
            """,
            finalConn);
        await using var final = await finalCmd.ExecuteReaderAsync();
        await Assert.That(await final.ReadAsync()).IsTrue();
        await Assert.That(final.GetInt32(0)).IsEqualTo(0);
        await Assert.That(final.GetInt32(1)).IsEqualTo(0);
        await Assert.That(final.GetInt32(2)).IsEqualTo(0).Because("the take-over kept the pool place, and the finish gave it back once");
        await Assert.That(final.GetInt32(3)).IsEqualTo(3).Because("the second host took the lease over in place, so the late hand-off of the first host's stalled step has a lease that is gone and changes nothing");
        await Assert.That(final.GetString(4)).IsEqualTo("Succeeded");
    }

    [Test]
    public async Task StaleCheckpointAfterSuccessfulWorkRequiresExactlyOneReviewWithoutRedispatch()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var endpoint = new Uri("http://127.0.0.1:1");
        await using var server = await StartServerHostAsync(db.ConnectionString, endpoint);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
        var connection = connectionScope.Connection;
        await using (var seed = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_run
                (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest,
                 generation, revision, status, current_node, updated_at)
            SELECT 'tenant', 'flow', 1, name, gen_random_uuid(), 'dep', repeat('a',64), 1, 1,
                   'Running', 'step1', clock_timestamp() - interval '10 seconds'
            FROM unnest(ARRAY['stranded','stranded-compact','superseded','different-revision','different-effect','different-identity','missing-result']) AS name;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope,
                 state_envelope, loop_iterations, staged_dispatch)
            SELECT run_id, revision, generation, current_node, 'effect1',
                   @state, '{}', @dispatch
            FROM bifrost_server.workflow_run;

            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT tenant, 'wf:flow@1:' || scope, CASE WHEN scope = 'superseded' THEN 2 ELSE 1 END
            FROM bifrost_server.workflow_run;

            INSERT INTO bifrost_allocation.intent
                (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                 deadline, work_id, admitted_at, fast_claim, fast_lease_id, revision, outcome_kind, result_reference, completed_at)
            SELECT tenant, gen_random_uuid(), 'wf:flow@1:' || scope, 1, 'default', 'first', sha256('request'::bytea),
                   CASE
                       WHEN scope = 'stranded-compact' THEN
                           jsonb_build_object(
                               'kind', 'workflow-step',
                               'deploymentId', deployment_id,
                               'graphDigest', graph_digest,
                               'workflowName', workflow_name,
                               'operationKey', 'first',
                               'effectScope', 'effect1',
                               'continuationContext', jsonb_build_object(
                                   'scope', scope,
                                   'currentNode', 'step1',
                                   'expectedRunRevision', 1))::text
                       ELSE
                           jsonb_build_object(
                               'kind', 'workflow-step',
                               'deploymentId', deployment_id,
                               'graphDigest', graph_digest,
                               'workflowName', workflow_name,
                               'workflowVersion', workflow_version,
                               'generation', generation,
                               'workflowScope', CASE WHEN scope = 'different-identity' THEN 'other' ELSE scope END,
                               'operationKey', 'first',
                               'effectScope', CASE WHEN scope = 'different-effect' THEN 'other' ELSE 'effect1' END,
                               'continuationContext', jsonb_build_object(
                                   'currentNode', 'step1',
                                   'expectedRunRevision', CASE WHEN scope = 'different-revision' THEN 2 ELSE 1 END))::text
                   END,
                   clock_timestamp() + interval '1 hour', gen_random_uuid(), clock_timestamp(), true, gen_random_uuid(),
                   CASE WHEN scope='missing-result' THEN 2 ELSE 1 END, 1, CASE WHEN scope='missing-result' THEN NULL ELSE '{"value":1}' END, clock_timestamp()
            FROM bifrost_server.workflow_run
            """, connection))
        {
            PgParamBuilder.For(seed.Parameters)
                .Text("state", JsonSerializer.Serialize(MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 0 })), WireOptions))
                .Text("dispatch", ServerWorkflowRuntime.SerializeStoredStagedDispatch(MakeDispatch("job", new StepValue(0), "first")));
            await seed.ExecuteNonQueryAsync();
        }

        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Assert.ThrowsAsync<OperationCanceledException>(() => runtime.RecoverInFlightWorkflowsAsync(cancelled.Token));
        await Task.WhenAll(runtime.RecoverInFlightWorkflowsAsync(default), runtime.RecoverInFlightWorkflowsAsync(default));
        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(server.App);
        await using var restarted = await StartServerHostAsync(db.ConnectionString, endpoint);
        await restarted.App.Services.GetRequiredService<ServerWorkflowRuntime>().RecoverInFlightWorkflowsAsync(default);

        await using var census = new NpgsqlCommand(
            """
            SELECT count(*) FILTER (WHERE status = 'ReviewRequired' AND revision = 2 AND scope IN ('stranded','stranded-compact','missing-result')),
                   count(*) FILTER (WHERE status = 'Running' AND revision = 1),
                   (SELECT count(*) FROM bifrost_server.workflow_operator_event WHERE action = 'ReviewRequired'),
                   (SELECT count(*) FROM bifrost_allocation.intent),
                   (SELECT count(*) FROM bifrost_allocation.workflow_pending),
                   (SELECT count(*) FROM bifrost_allocation.open_work)
            FROM bifrost_server.workflow_run
            """, connection);
        await using var reader = await census.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        await Assert.That(reader.GetInt64(0)).IsEqualTo(3L);
        await Assert.That(reader.GetInt64(1)).IsEqualTo(4L);
        await Assert.That(reader.GetInt64(2)).IsEqualTo(3L);
        await Assert.That(reader.GetInt64(3)).IsEqualTo(7L);
        await Assert.That(reader.GetInt64(4)).IsEqualTo(0L);
        await Assert.That(reader.GetInt64(5)).IsEqualTo(0L);
    }

    private static TimeSpan ResolveSoakDuration()
    {
        string? raw = Environment.GetEnvironmentVariable("BIFROST_SOAK_DURATION");
        if (string.IsNullOrWhiteSpace(raw))
        {
            return TimeSpan.FromSeconds(9);
        }

        string trimmed = raw.Trim();
        if (trimmed.EndsWith("ms", StringComparison.OrdinalIgnoreCase) &&
            double.TryParse(trimmed[..^2], NumberStyles.Float, CultureInfo.InvariantCulture, out double ms))
        {
            return TimeSpan.FromMilliseconds(Math.Max(1000.0, ms));
        }

        if (trimmed.EndsWith('s') &&
            double.TryParse(trimmed[..^1], NumberStyles.Float, CultureInfo.InvariantCulture, out double secs))
        {
            return TimeSpan.FromSeconds(Math.Max(1.0, secs));
        }

        if (trimmed.EndsWith('m') &&
            double.TryParse(trimmed[..^1], NumberStyles.Float, CultureInfo.InvariantCulture, out double mins))
        {
            return TimeSpan.FromMinutes(Math.Max(0.1, mins));
        }

        if (trimmed.EndsWith('h') &&
            double.TryParse(trimmed[..^1], NumberStyles.Float, CultureInfo.InvariantCulture, out double hours))
        {
            return TimeSpan.FromHours(Math.Max(0.05, hours));
        }

        if (TimeSpan.TryParse(trimmed, CultureInfo.InvariantCulture, out var parsed) && parsed > TimeSpan.Zero)
        {
            return parsed;
        }

        throw new InvalidOperationException($"Unsupported BIFROST_SOAK_DURATION value '{raw}'.");
    }

    private sealed record SoakAck(string Scope, Guid Run, DateTimeOffset Submitted, double ElapsedMs);

    private sealed record SoakHistory(string Scope, Guid Run, string Status, int Revision, string[] Steps);

    private static async Task WriteSoakEvidenceAsync(string? path, object value)
    {
        if (path is not null)
        {
            await File.AppendAllTextAsync(path, JsonSerializer.Serialize(value) + Environment.NewLine);
        }
    }

    private static async Task<(string[] Receipts, SoakHistory[] Histories)> ReconcileSoakWindowAsync(
        string connectionString, NpgsqlDataSource journal, SoakAck[] expected)
    {
        await using var connection = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        await using var histories = new NpgsqlCommand(
            """
            SELECT wr.scope, wr.run_id, wr.status, wr.revision,
                   ARRAY(SELECT cp.node_key FROM bifrost_server.workflow_checkpoint cp
                         WHERE cp.run_id = wr.run_id AND cp.node_key IS NOT NULL ORDER BY cp.revision)
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = 'tenant-soak'
            ORDER BY wr.scope COLLATE "C"
            """, connection.Connection);
        var observed = new List<SoakHistory>(expected.Length);
        await using (var reader = await histories.ExecuteReaderAsync())
        {
            foreach (var ack in expected)
            {
                await Assert.That(await reader.ReadAsync()).IsTrue();
                await Assert.That(reader.GetString(0)).IsEqualTo(ack.Scope);
                await Assert.That(reader.GetGuid(1)).IsEqualTo(ack.Run);
                await Assert.That(reader.GetString(2)).IsEqualTo("Succeeded");
                await Assert.That(reader.GetInt32(3)).IsEqualTo(4);
                string[] steps = reader.GetFieldValue<string[]>(4);
                await Assert.That(steps.SequenceEqual(["step-1", "step-2", "step-3"])).IsTrue();
                observed.Add(new SoakHistory(reader.GetString(0), reader.GetGuid(1), reader.GetString(2), reader.GetInt32(3), steps));
            }

            await Assert.That(await reader.ReadAsync()).IsFalse();
        }

        await using var drain = new NpgsqlCommand("""
            SELECT (SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = 'tenant-soak')
                 + (SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = 'tenant-soak')
                 + (SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = 'tenant-soak' AND outcome_kind IS NULL)
                 + (SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = 'tenant-soak' AND lease_id IS NOT NULL)
            """, connection.Connection);
        await Assert.That(await drain.ExecuteScalarAsync()).IsEqualTo(0L);
        string[] scopes = [.. expected.Select(static ack => ack.Scope)];
        await using var receipts = journal.CreateCommand("SELECT scope, effect FROM receiver WHERE scope = ANY($1) ORDER BY scope COLLATE \"C\"");
        PgParamBuilder.For(receipts.Parameters).TextArray(scopes);
        await using var rows = await receipts.ExecuteReaderAsync();
        var effects = new List<string>();
        foreach (var scope in scopes)
        {
            await Assert.That(await rows.ReadAsync()).IsTrue();
            await Assert.That(rows.GetString(0)).IsEqualTo(scope);
            effects.Add(rows.GetString(1));
        }

        await Assert.That(await rows.ReadAsync()).IsFalse();
        return ([.. effects], [.. observed]);
    }

    [Test]
    public async Task CompactGrantPayloadOmitsDefaultDigestAndDerivableScopesAndRoundTripsIdenticallyWithLegacyPayload()
    {
        Guid jobInvocationId = Guid.CreateVersion7();
        string standaloneScope = "server-jobs:server-default";
        JsonElement input = JsonSerializer.SerializeToElement(new { amount = 42 }, WireOptions);

        var compactJob = ServerWorkflowRuntime.CreateCompactGrantPayload(
            kind: "job",
            deploymentId: null,
            graphDigest: ServerWorkflowRuntime.EmptyGraphDigest,
            workflowName: null,
            workflowVersion: 1,
            workflowScope: null,
            generation: 1L,
            jobName: "echo-job",
            jobVersion: 1,
            operationKey: "op-compact-1",
            requestSchemaId: null,
            effectScope: jobInvocationId.ToString("N"),
            hydratePriorMemos: false,
            input: input,
            continuationContext: null,
            invocationId: jobInvocationId,
            intentScope: standaloneScope);

        string compactJson = JsonSerializer.Serialize(compactJob, WireOptions);
        await Assert.That(compactJson.Contains("graphDigest", StringComparison.Ordinal)).IsFalse();
        await Assert.That(compactJson.Contains("effectScope", StringComparison.Ordinal)).IsFalse();
        await Assert.That(compactJson.Contains("workflowScope", StringComparison.Ordinal)).IsFalse();
        await Assert.That(compactJson.Contains("hydratePriorMemos", StringComparison.Ordinal)).IsFalse();

        string legacyJson = JsonSerializer.Serialize(
            new
            {
                kind = "job",
                graphDigest = ServerWorkflowRuntime.EmptyGraphDigest,
                workflowVersion = 1,
                generation = 1L,
                jobName = "echo-job",
                jobVersion = 1,
                operationKey = "op-compact-1",
                effectScope = jobInvocationId.ToString("N"),
                hydratePriorMemos = false,
                input = new { amount = 42 },
            },
            WireOptions);

        var fromCompact = ServerWorkflowRuntime.DeserializeAndHydrateGrantPayload(compactJson, jobInvocationId, standaloneScope)!;
        var fromLegacy = ServerWorkflowRuntime.DeserializeAndHydrateGrantPayload(legacyJson, jobInvocationId, standaloneScope)!;

        await Assert.That(fromCompact.EffectiveGraphDigest).IsEqualTo(fromLegacy.EffectiveGraphDigest);
        await Assert.That(fromCompact.EffectScope).IsEqualTo(fromLegacy.EffectScope);
        await Assert.That(fromCompact.WorkflowScope).IsEqualTo(fromLegacy.WorkflowScope);
        await Assert.That(fromCompact.EffectiveWorkflowVersion).IsEqualTo(fromLegacy.EffectiveWorkflowVersion);
        await Assert.That(fromCompact.EffectiveGeneration).IsEqualTo(fromLegacy.EffectiveGeneration);
        await Assert.That(fromCompact.JobName).IsEqualTo(fromLegacy.JobName);
        await Assert.That(fromCompact.OperationKey).IsEqualTo(fromLegacy.OperationKey);

        Guid stepInvocationId = Guid.CreateVersion7();
        string customDigest = new('a', 64);
        string customEffect = Guid.CreateVersion7().ToString("N");
        var explicitStep = ServerWorkflowRuntime.CreateCompactGrantPayload(
            kind: "workflow-step",
            deploymentId: "dep-custom",
            graphDigest: customDigest,
            workflowName: "order-wf",
            workflowVersion: 3,
            workflowScope: "order-scope-9",
            generation: 2L,
            jobName: "charge-step",
            jobVersion: 2,
            operationKey: "op-step-9",
            requestSchemaId: "order.charge",
            effectScope: customEffect,
            hydratePriorMemos: true,
            input: input,
            continuationContext: null,
            invocationId: stepInvocationId,
            intentScope: "order-scope-9");

        string explicitStepJson = JsonSerializer.Serialize(explicitStep, WireOptions);
        await Assert.That(explicitStepJson.Contains("workflowScope", StringComparison.Ordinal)).IsFalse();
        var hydratedExplicit = ServerWorkflowRuntime.DeserializeAndHydrateGrantPayload(explicitStepJson, stepInvocationId, "order-scope-9")!;
        await Assert.That(hydratedExplicit.EffectiveGraphDigest).IsEqualTo(customDigest);
        await Assert.That(hydratedExplicit.EffectScope).IsEqualTo(customEffect);
        await Assert.That(hydratedExplicit.WorkflowScope).IsEqualTo("order-scope-9");
        await Assert.That(hydratedExplicit.EffectiveWorkflowVersion).IsEqualTo(3);
        await Assert.That(hydratedExplicit.EffectiveGeneration).IsEqualTo(2L);
        await Assert.That(hydratedExplicit.DeploymentId).IsEqualTo("dep-custom");
        await Assert.That(hydratedExplicit.JobVersion).IsEqualTo(2);
        await Assert.That(hydratedExplicit.HydratePriorMemos).IsTrue();
    }

    [Test]
    public async Task UnkeyedServerJobsSupersedeAndExpiredLeaseRecoveryPerformZeroOpenWorkWritesWhileMaintainingExactPoolCounters()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        long baselineOpenWorkWrites = await ReadOpenWorkWriteCountAsync(db.ConnectionString);
        var parkedCancelStep = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseCancelStep = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var workerApp = await StartSdkWorkerAsync(
            configureOptions: opts => opts.DeploymentName = "dep-zero-open",
            configureServices: null,
            configureHandlers: (registry, _) =>
            {
                registry
                    .AddJobHandler<StepValue, StepValue>("fast-echo", 1, (_, input, _) =>
                        ValueTask.FromResult(new StepValue(input.Value + 1)))
                    .AddWorkflowEvaluator("cancel-wf", 1, "recovery.state", 1, (item, _) =>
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
                                    NextNode = "slow-node",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = MakeDispatch("slow-cancellable-step", new StepValue(1), "op-cancel-s1"),
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                    })
                    .AddJobHandler<StepValue, StepValue>("slow-cancellable-step", 1, async (_, input, ct) =>
                    {
                        parkedCancelStep.TrySetResult(true);
                        await releaseCancelStep.Task.WaitAsync(ct);
                        return input;
                    });
            });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverApp.BaseUri;
        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        string defaultPool = serverApp.App.Services.GetRequiredService<BifrostServerOptions>().DefaultPool;
        runtime.RegisterWorkflowRoute("dep-zero-open", ServerWorkflowRuntime.EmptyGraphDigest, "cancel-wf", 1);

        try
        {
            var jobRequests = Enumerable.Range(0, 16)
                .Select(i => new ServerJobStartRequest
                {
                    JobName = "fast-echo",
                    JobVersion = 1,
                    OperationKey = $"fast-echo-{i}",
                    Input = new StepValue(i),
                })
                .ToArray();
            IReadOnlyList<Guid> jobIds = await runtime.StartJobBatchAsync("tenant-zow", jobRequests);
            await Assert.That(jobIds.Count).IsEqualTo(16);

            for (int i = 0; i < jobIds.Count; i++)
            {
                await WaitForJobSuccessAsync(runtime, jobIds[i]);
            }

            using var client = CreateHttp2Client(serverApp.BaseUri, "tenant-zow");
            var wfStartResp = await client.PostAsync(
                "/bifrost/v1/workflows:start",
                JsonContent(new ServerWorkflowStartRequest
                {
                    WorkflowName = "cancel-wf",
                    WorkflowVersion = 1,
                    Scope = "scope-cancel-zow",
                    DeploymentId = "dep-zero-open",
                    InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 1 }, WireOptions)),
                }));
            await Assert.That(wfStartResp.StatusCode).IsEqualTo(HttpStatusCode.Created);
            await parkedCancelStep.Task.WaitAsync(TimeSpan.FromSeconds(5));

            await using (var midConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
            {
                var midConn = midConnScope.Connection;
                await using var midCmd = new NpgsqlCommand(
                    """
                    SELECT (SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1),
                           coalesce((SELECT active_count FROM bifrost_allocation.pool_tenant_active WHERE pool = $1 AND tenant = 'tenant-zow'), 0),
                           (SELECT count(*)::integer FROM bifrost_allocation.intent
                            WHERE pool = $1 AND work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                              AND fast_claim AND fairness_key IS NULL)
                           + (SELECT count(*)::integer FROM bifrost_server.workflow_slot WHERE pool = $1),
                           (SELECT count(*)::integer FROM bifrost_server.workflow_slot WHERE pool = $1 AND scope = 'scope-cancel-zow')
                    """,
                    midConn);
                PgParamBuilder.For(midCmd.Parameters).Text(defaultPool);
                await using var mid = await midCmd.ExecuteReaderAsync();
                await Assert.That(await mid.ReadAsync()).IsTrue();
                int midActive = mid.GetInt32(0);
                await Assert.That(midActive).IsGreaterThanOrEqualTo(1);
                await Assert.That(midActive).IsEqualTo(mid.GetInt32(2)).Because("pool.active_count is a count of the open unkeyed fast_claim carriers and the slot rows");
                await Assert.That(mid.GetInt32(1)).IsEqualTo(mid.GetInt32(2)).Because("one tenant holds every open carrier and slot in this test");
                await Assert.That(mid.GetInt32(3)).IsEqualTo(1).Because("the parked step of the fused run holds a kernel lease");
            }

            var pauseResp = await client.PostAsync(
                "/bifrost/v1/workflows:pause",
                JsonContent(new { workflowName = "cancel-wf", workflowVersion = 1, scope = "scope-cancel-zow", actor = "op-test", reason = "verify-supersede-counter" }));
            await Assert.That(pauseResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
            releaseCancelStep.TrySetResult(true);

            await using var verifyConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
            var verifyConn = verifyConnScope.Connection;
            for (int spin = 0; spin < 100; spin++)
            {
                await using var actCmd = new NpgsqlCommand(
                    "SELECT coalesce((SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1), 0)",
                    verifyConn);
                PgParamBuilder.For(actCmd.Parameters).Text(defaultPool);
                if ((int)(await actCmd.ExecuteScalarAsync())! == 0)
                {
                    break;
                }

                await Task.Delay(20);
            }

            await using var finalCmd = new NpgsqlCommand(
                """
                SELECT
                    coalesce((SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1), 0),
                    coalesce((SELECT active_count FROM bifrost_allocation.pool_tenant_active WHERE pool = $1 AND tenant = 'tenant-zow'), 0),
                    (SELECT count(*) FROM bifrost_allocation.open_work),
                    coalesce((SELECT n_tup_ins + n_tup_del FROM pg_stat_user_tables WHERE schemaname = 'bifrost_allocation' AND relname = 'open_work'), 0),
                    (SELECT count(*) FROM bifrost_server.workflow_slot),
                    (SELECT count(*) FROM bifrost_server.workflow_run WHERE lease_id IS NOT NULL OR lease_expires_at IS NOT NULL)
                """,
                verifyConn);
            PgParamBuilder.For(finalCmd.Parameters).Text(defaultPool);
            await using var reader = await finalCmd.ExecuteReaderAsync();
            await Assert.That(await reader.ReadAsync()).IsTrue();
            await Assert.That(reader.GetInt32(0)).IsEqualTo(0);
            await Assert.That(reader.GetInt32(1)).IsEqualTo(0);
            await Assert.That(reader.GetInt64(2)).IsEqualTo(0L);
            await Assert.That(reader.GetInt64(3) - baselineOpenWorkWrites).IsEqualTo(0L);
            await Assert.That(reader.GetInt64(4)).IsEqualTo(0L).Because("the pause released the slot of the kernel lease in its transaction");
            await Assert.That(reader.GetInt64(5)).IsEqualTo(0L).Because("the pause cleared the lease on the run row");
        }
        finally
        {
            releaseCancelStep.TrySetResult(true);
        }

        static async ValueTask WaitForJobSuccessAsync(ServerWorkflowRuntime runtime, Guid jobId)
        {
            ServerJobStatusReceipt? receipt = null;
            for (int spin = 0; spin < 100; spin++)
            {
                receipt = await runtime.GetJobStatusAsync("tenant-zow", jobId);
                if (receipt?.Status == "Succeeded")
                {
                    break;
                }

                await Task.Delay(15);
            }

            await Assert.That(receipt?.Status).IsEqualTo("Succeeded");
        }
    }

    private static async Task<long> ReadOpenWorkWriteCountAsync(string connectionString)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT pg_stat_force_next_flush(), pg_stat_clear_snapshot();
            SELECT coalesce((SELECT n_tup_ins + n_tup_del FROM pg_stat_user_tables WHERE schemaname = 'bifrost_allocation' AND relname = 'open_work'), 0)::bigint;
            """,
            connScope.Connection);
        await using var reader = await cmd.ExecuteReaderAsync();
        await reader.NextResultAsync();
        return await reader.ReadAsync() ? reader.GetInt64(0) : 0L;
    }

    [Test]
    public async Task PoolWithKernelLeaseInFlightCannotBecomeShardedUntilTheLeaseIsGone()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var parked = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var workerApp = await StartSdkWorkerAsync(
            configureOptions: opts => opts.DeploymentName = "dep-shard-refuse",
            configureServices: null,
            configureHandlers: (registry, _) =>
            {
                registry
                    .AddWorkflowEvaluator("shard-refuse-wf", 1, "recovery.state", 1, (item, _) =>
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
                                    NextNode = "only-node",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = MakeDispatch("shard-refuse-step", new StepValue(1), "op-shard-refuse-s1"),
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                    })
                    .AddJobHandler<StepValue, StepValue>("shard-refuse-step", 1, async (ctx, input, ct) =>
                    {
                        parked.TrySetResult(true);
                        await release.Task.WaitAsync(ct);
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 2 }, WireOptions)),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        });
                        return input;
                    });
            });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverApp.BaseUri;
        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        string pool = serverApp.App.Services.GetRequiredService<BifrostServerOptions>().DefaultPool;
        runtime.RegisterWorkflowRoute("dep-shard-refuse", ServerWorkflowRuntime.EmptyGraphDigest, "shard-refuse-wf", 1);

        try
        {
            await runtime.StartWorkflowAsync(
                "tenant-shard",
                new ServerWorkflowStartRequest
                {
                    WorkflowName = "shard-refuse-wf",
                    WorkflowVersion = 1,
                    Scope = "shard-run-1",
                    DeploymentId = "dep-shard-refuse",
                    InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 1 }, WireOptions)),
                });
            await parked.Task.WaitAsync(TimeSpan.FromSeconds(5));

            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
            var conn = connScope.Connection;

            const string EnsureShardsSql = """
                SELECT bifrost_allocation.ensure_pool_shards(
                    p.pool, 2, p.workflow_capacity, p.workflow_tenant_capacity, 0, 0, coalesce(p.virtual_policy, ''),
                    1, p.relaxed_sizing_input, p.relaxed_explicit, p.relaxed_stripes)
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = $1
                """;
            await using (var relax = new NpgsqlCommand(
                "UPDATE bifrost_allocation.pool SET relaxed_version = 1, relaxed_sizing_input = 8, relaxed_explicit = true, relaxed_stripes = 8 WHERE pool = $1",
                conn))
            {
                PgParamBuilder.For(relax.Parameters).Text(pool);
                await Assert.That(await relax.ExecuteNonQueryAsync()).IsEqualTo(1);
            }

            PostgresException? refused = null;
            try
            {
                await using var ensure = new NpgsqlCommand(EnsureShardsSql, conn);
                PgParamBuilder.For(ensure.Parameters).Text(pool);
                await ensure.ExecuteScalarAsync();
            }
            catch (PostgresException error)
            {
                refused = error;
            }

            await Assert.That(refused).IsNotNull().Because(
                "the shard counts are built from intent rows, and the parked step holds a kernel lease, which has a slot row and no intent row");
            await Assert.That(refused!.MessageText).Contains("cannot become sharded");

            await using (var counts = new NpgsqlCommand(
                """
                SELECT (SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1),
                       (SELECT count(*)::int FROM bifrost_allocation.pool_shard WHERE pool = $1),
                       (SELECT count(*)::int FROM bifrost_server.workflow_slot WHERE pool = $1)
                """,
                conn))
            {
                PgParamBuilder.For(counts.Parameters).Text(pool);
                await using var reader = await counts.ExecuteReaderAsync();
                await Assert.That(await reader.ReadAsync()).IsTrue();
                await Assert.That(reader.GetInt32(0)).IsEqualTo(1).Because("the refusal changed no count");
                await Assert.That(reader.GetInt32(1)).IsEqualTo(0).Because("the refusal made no shard");
                await Assert.That(reader.GetInt32(2)).IsEqualTo(1);
            }

            release.TrySetResult(true);
            var settled = await runtime.AttachWorkflowAsync("tenant-shard", "shard-refuse-wf", 1, "shard-run-1")
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(10));
            await Assert.That(settled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);

            await using var ensureAgain = new NpgsqlCommand(EnsureShardsSql, conn);
            PgParamBuilder.For(ensureAgain.Parameters).Text(pool);
            await Assert.That((int)(await ensureAgain.ExecuteScalarAsync())!).IsGreaterThanOrEqualTo(1);
        }
        finally
        {
            release.TrySetResult(true);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RotatedStepTwoUnconfirmedExternalEffectQuarantinesRunInReviewRequiredWithoutRotatingToStepThree(bool carrierLeases)
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var harness = new ServerLeaseFaultHarness();
        var barrier = harness.StopAt(ServerLeaseCheckpoint.AfterEffectPermit, attempt: 1);
        int step3Calls = 0;

        await using var workerApp = await StartSdkWorkerAsync(
            configureOptions: opts => opts.DeploymentName = "dep-rot-quarantine",
            configureServices: services => services.AddHttpContextAccessor(),
            configureHandlers: (registry, sp) =>
            {
                registry
                    .AddWorkflowEvaluator("rot-effect-flow", 1, "recovery.state", 1, (item, _) =>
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
                                    NextNode = "step-1",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = MakeDispatch("rot-s1", new StepValue(10), "op-rot-s1"),
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                    })
                    .AddJobHandler<StepValue, StepValue>("rot-s1", 1, (ctx, input, _) =>
                    {
                        int next = input.Value + 5;
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = next }, WireOptions)),
                            NextNode = "step-2",
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            NextDispatch = MakeDispatch("rot-s2-effect", new StepValue(next), "op-rot-s2"),
                        });
                        return ValueTask.FromResult(new StepValue(next));
                    })
                    .AddJobHandler<StepValue, StepValue>("rot-s2-effect", 1, async (ctx, input, ct) =>
                    {
                        var httpAccessor = sp().GetRequiredService<IHttpContextAccessor>();
                        var res = await ctx.ExecuteExternalEffectAsync<StepValue>(
                            "wire:transfer:rot2",
                            "bank.wires",
                            input,
                            async effectCt =>
                            {
                                await harness.ReachAsync(
                                    ServerLeaseCheckpoint.AfterEffectPermit,
                                    CaptureCredentials(ctx),
                                    onInterruptAbort: () => httpAccessor.HttpContext?.Abort(),
                                    cancellationToken: effectCt);
                                return new StepValue(input.Value * 2);
                            },
                            cancellationToken: ct);
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = res.Value }, WireOptions)),
                            NextNode = "step-3",
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            NextDispatch = MakeDispatch("rot-s3", res, "op-rot-s3"),
                        });
                        return res;
                    })
                    .AddJobHandler<StepValue, StepValue>("rot-s3", 1, (_, input, _) =>
                    {
                        Interlocked.Increment(ref step3Calls);
                        return ValueTask.FromResult(input);
                    });
            });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri);
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverApp.BaseUri;
        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.AdmitThroughAllocatorOnly = carrierLeases;
        runtime.RegisterWorkflowRoute("dep-rot-quarantine", ServerWorkflowRuntime.EmptyGraphDigest, "rot-effect-flow", 1);

        using var client = CreateHttp2Client(serverApp.BaseUri, "tenant-rot-i4");
        var startResp = await client.PostAsync(
            "/bifrost/v1/workflows:start",
            JsonContent(new ServerWorkflowStartRequest
            {
                WorkflowName = "rot-effect-flow",
                WorkflowVersion = 1,
                Scope = "run-rot-i4",
                DeploymentId = "dep-rot-quarantine",
                InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 10 }, WireOptions)),
            }));
        await Assert.That(startResp.StatusCode).IsEqualTo(HttpStatusCode.Created);

        _ = await barrier.Reached.WaitAsync(TimeSpan.FromSeconds(10));

        await using (var permitConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var permitConn = permitConnScope.Connection;
            await using var permitCmd = new NpgsqlCommand(
                """
                SELECT (SELECT count(*)::int FROM bifrost_server.workflow_slot),
                       (SELECT count(*)::int FROM bifrost_server.workflow_run WHERE tenant = 'tenant-rot-i4' AND (lease_id IS NOT NULL OR lease_expires_at IS NOT NULL)),
                       (SELECT count(*)::int FROM bifrost_allocation.intent AS i
                        JOIN bifrost_effects.review_case AS rc ON rc.tenant = i.tenant AND rc.invocation_id = i.invocation_id AND rc.work_id = i.work_id
                        WHERE i.tenant = 'tenant-rot-i4' AND i.outcome_kind IS NULL AND i.lease_id IS NOT NULL AND i.lease_expires_at > clock_timestamp()),
                       coalesce((SELECT sum(active_count) FROM bifrost_allocation.pool), 0)::int,
                       coalesce((SELECT sum(active_count) FROM bifrost_allocation.pool_tenant_active WHERE tenant = 'tenant-rot-i4'), 0)::int,
                       (SELECT count(*)::int FROM bifrost_allocation.intent
                        WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND fast_claim AND fairness_key IS NULL)
                """,
                permitConn);
            await using var permit = await permitCmd.ExecuteReaderAsync();
            await Assert.That(await permit.ReadAsync()).IsTrue();
            await Assert.That(permit.GetInt32(0)).IsEqualTo(0).Because("an effect permit refers to an intent row, so the permit transaction moved the pool place from the slot row to a carrier intent row");
            await Assert.That(permit.GetInt32(1)).IsEqualTo(0).Because("the lease left the run row");
            await Assert.That(permit.GetInt32(2)).IsEqualTo(1).Because("the permit refers to a live intent row with the lease of the step");
            if (!carrierLeases)
            {
                await Assert.That(permit.GetInt32(3)).IsEqualTo(1).Because("the run still holds one pool place");
                await Assert.That(permit.GetInt32(4)).IsEqualTo(1);
                await Assert.That(permit.GetInt32(5)).IsEqualTo(1).Because("pool.active_count is the count of open carriers plus slot rows");
            }
        }

        barrier.Interrupt();

        var attachResp = await client.GetAsync("/bifrost/v1/workflows/rot-effect-flow/1:attach?scope=run-rot-i4");
        await Assert.That(attachResp.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var settled = (await JsonSerializer.DeserializeAsync<ServerWorkflowSnapshot>(
            await attachResp.Content.ReadAsStreamAsync(),
            WireOptions))!;

        await Assert.That(settled.Status).IsEqualTo(ServerWorkflowRunStatus.ReviewRequired);
        await Assert.That(Volatile.Read(ref step3Calls)).IsEqualTo(0);
    }

    private static async Task<(long HeapPages, long BTreePages)> PrunePriorWindowAndMeasurePagesAsync(
        string connectionString,
        string tenant)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var conn = connScope.Connection;

        for (int spin = 0; spin < 100; spin++)
        {
            await using var openCmd = new NpgsqlCommand(
                "SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1 AND outcome_kind IS NULL",
                conn);
            PgParamBuilder.For(openCmd.Parameters).Text(tenant);
            long openCount = (long)(await openCmd.ExecuteScalarAsync())!;
            if (openCount == 0L)
            {
                break;
            }

            await Task.Delay(10);
        }

        string[] pruneStatements =
        [
            "DELETE FROM bifrost_server.workflow_checkpoint AS cp USING bifrost_server.workflow_run AS wr WHERE cp.run_id = wr.run_id AND wr.tenant = $1 AND wr.status = 'Succeeded'",
            "DELETE FROM bifrost_server.workflow_run WHERE tenant = $1 AND status = 'Succeeded'",
            "DELETE FROM bifrost_allocation.outcome WHERE tenant = $1",
            "DELETE FROM bifrost_allocation.open_work WHERE tenant = $1",
            "DELETE FROM bifrost_allocation.intent WHERE tenant = $1 AND outcome_kind IS NOT NULL",
            "DELETE FROM bifrost_allocation.generation AS g WHERE g.tenant = $1 AND (g.scope LIKE 'soak-%' OR g.scope LIKE 'wf:%:soak-%') AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i WHERE i.tenant = g.tenant AND i.scope = g.scope)",
        ];
        foreach (string sql in pruneStatements)
        {
            await using var pruneCmd = new NpgsqlCommand(sql, conn);
            PgParamBuilder.For(pruneCmd.Parameters).Text(tenant);
            await pruneCmd.ExecuteNonQueryAsync();
        }

        QualifiedPgObject[] tables =
        [
            PgIdentifier.Qualify("bifrost_server", "workflow_run"),
            PgIdentifier.Qualify("bifrost_server", "workflow_checkpoint"),
            PgIdentifier.Qualify("bifrost_server", "workflow_slot"),
            PgIdentifier.Qualify("bifrost_allocation", "intent"),
            PgIdentifier.Qualify("bifrost_allocation", "outcome"),
            PgIdentifier.Qualify("bifrost_allocation", "open_work"),
            PgIdentifier.Qualify("bifrost_allocation", "workflow_pending"),
            PgIdentifier.Qualify("bifrost_allocation", "generation"),
        ];
        foreach (var table in tables)
        {
            await using var vac = new NpgsqlCommand($"VACUUM (ANALYZE) {table}", conn);
            await vac.ExecuteNonQueryAsync();
        }

        await using var pagesCmd = new NpgsqlCommand(
            """
            SELECT
                COALESCE(SUM(c.relpages) FILTER (WHERE c.relkind = 'r'), 0)::bigint,
                COALESCE(SUM(c.relpages) FILTER (WHERE c.relkind = 'i'), 0)::bigint
            FROM pg_class AS c
            JOIN pg_namespace AS n ON n.oid = c.relnamespace
            WHERE n.nspname IN ('bifrost_server', 'bifrost_allocation')
              AND c.relkind IN ('r', 'i')
            """,
            conn);
        await using var reader = await pagesCmd.ExecuteReaderAsync();
        await Assert.That(await reader.ReadAsync()).IsTrue();
        return (reader.GetInt64(0), reader.GetInt64(1));
    }

    private static async Task<string[]> ReadVisitedNodesAsync(
        string connectionString,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            """
            SELECT COALESCE((
                SELECT jsonb_agg(cp.node_key ORDER BY cp.revision ASC)::text
                FROM bifrost_server.workflow_checkpoint AS cp
                WHERE cp.run_id = wr.run_id AND cp.node_key IS NOT NULL), '[]')
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(workflowName)
            .Int(workflowVersion)
            .Text(scope);
        string raw = (string)(await cmd.ExecuteScalarAsync())!;
        using var doc = JsonDocument.Parse(raw);
        return doc.RootElement.EnumerateArray().Select(e => e.GetString()!).ToArray();
    }

    private static CapturedLeaseCredentials CaptureCredentials(HandlerAttemptContext ctx) =>
        new(
            ctx.Tenant,
            ctx.ContinuationContext?.Scope ?? "job-scope",
            ctx.InvocationId,
            ctx.WorkId,
            ctx.EffectScope,
            ctx.LeaseToken,
            ctx.Generation,
            ctx.Attempt);

    private static StagedDispatchIntentV1 MakeDispatch(string jobName, StepValue payload, string opPrefix) =>
        new()
        {
            JobName = jobName,
            JobVersion = 1,
            Request = payload,
            RequestSchemaId = "recovery.step",
            OperationKey = opPrefix,
            DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", CultureInfo.InvariantCulture),
        };

    private static StateEnvelopeV1 MakeStateEnvelope(JsonElement payload) =>
        new()
        {
            SchemaId = "recovery.state",
            SchemaVersion = 1,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };

    private static StateEnvelopeV1 MakeSoakEnvelope(int count)
    {
        JsonElement payload = JsonSerializer.SerializeToElement(new { count }, WireOptions);
        return new StateEnvelopeV1
        {
            SchemaId = "soak.state",
            SchemaVersion = 1,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };
    }

    private static JsonElement ToJsonElement(object? raw) =>
        raw is JsonElement el ? el : JsonSerializer.SerializeToElement(raw, WireOptions);

    private static string? GetBaseConnectionString() =>
        Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") is { Length: > 0 } conn ? conn : null;

    private static ByteArrayContent JsonContent<T>(T value)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(value, WireOptions);
        var content = new ByteArrayContent(bytes);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return content;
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

    /// <summary>
    /// A step whose stream breaks and whose lease ends before the host can answer runs again with the next attempt number,
    /// also when the recovery started that attempt. The run does not stay without an owner.
    /// </summary>
    [Test]
    [Arguments(false, 1)]
    [Arguments(true, 1)]
    [Arguments(true, 2)]
    public async Task AStepWhoseLeaseEndsWithItsStreamRunsAgain(bool carrier, int lost)
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        await using var db = await PrivateDatabase.CreateAsync(GetBaseConnectionString()!);
        var attempts = new ConcurrentQueue<int>();
        await using var workerApp = await StartSdkWorkerAsync(
            opts => opts.DeploymentName = "dep-lost",
            services => services.AddHttpContextAccessor(),
            (registry, sp) => registry
                .AddWorkflowEvaluator("lost-flow", 1, "recovery.state", 1, (item, _) => ValueTask.FromResult(new BindingEvaluateResultV1
                {
                    ItemId = item.ItemId,
                    Succeeded = item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart,
                    Continuation = new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = 0,
                        NextState = item.CurrentState!,
                        NextNode = "step-1",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        NextDispatch = MakeDispatch("lost-step", new StepValue(1), "op-lost"),
                    },
                }))
                .AddJobHandler<StepValue, StepValue>("lost-step", 1, async (ctx, input, ct) =>
                {
                    attempts.Enqueue(ctx.Attempt);
                    if (attempts.Count <= lost)
                    {
                        sp().GetRequiredService<IHttpContextAccessor>().HttpContext!.Abort();
                        await Task.Delay(Timeout.Infinite, ct);
                    }

                    ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = ctx.ContinuationContext!.ExpectedRunRevision,
                        NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 2 }, WireOptions)),
                        NextNode = null,
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                    });
                    return new StepValue(2);
                }));
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, TimeSpan.FromSeconds(2));
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = server.BaseUri;
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.AdmitThroughAllocatorOnly = carrier;
        runtime.RegisterWorkflowRoute("dep-lost", new string('1', 64), "lost-flow", 1);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        runtime.AfterAttemptLostProbe = async ct =>
        {
            await using var live = source.CreateCommand(
                "SELECT EXISTS (SELECT 1 FROM bifrost_allocation.intent WHERE outcome_kind IS NULL AND lease_expires_at > clock_timestamp()) OR EXISTS (SELECT 1 FROM bifrost_server.workflow_run WHERE lease_expires_at > clock_timestamp())");
            while (await live.ExecuteScalarAsync(ct) is true)
            {
                await Task.Delay(1, ct);
            }
        };
        await runtime.StartWorkflowAsync("tenant-lost", new ServerWorkflowStartRequest
        {
            WorkflowName = "lost-flow",
            WorkflowVersion = 1,
            Scope = "lost",
            DeploymentId = "dep-lost",
            OperationKey = "op-start",
            InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 1 }, WireOptions)),
        });
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var finished = await runtime.AttachWorkflowAsync("tenant-lost", "lost-flow", 1, "lost", limit.Token);

        await Assert.That(finished?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(attempts.ToArray()).IsEquivalentTo(Enumerable.Range(1, lost + 1));
    }

    /// <summary>
    /// A step fails, and its lease ends while the worker evaluates the failure. The step runs again, and the run then ends
    /// <c>Failed</c>. It does not stay without an owner.
    /// </summary>
    [Test]
    public async Task AFailureWhoseLeaseEndsWhileTheWorkerEvaluatesItRunsAgain()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        await using var db = await PrivateDatabase.CreateAsync(GetBaseConnectionString()!);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var attempts = new ConcurrentQueue<int>();
        int failures = 0;
        await using var workerApp = await StartSdkWorkerAsync(
            opts => opts.DeploymentName = "dep-lost",
            configureServices: null,
            (registry, _) => registry
                .AddWorkflowEvaluator("lost-flow", 1, "recovery.state", 1, async (item, ct) =>
                {
                    if (item.EvaluateKind != BindingEvaluateKindV1.WorkflowStart)
                    {
                        if (Interlocked.Increment(ref failures) == 1)
                        {
                            await CreateCommandAsync(source, ct);
                        }

                        return new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false };
                    }

                    return new BindingEvaluateResultV1
                    {
                        ItemId = item.ItemId,
                        Succeeded = true,
                        Continuation = new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = 0,
                            NextState = item.CurrentState!,
                            NextNode = "step-1",
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                            NextDispatch = MakeDispatch("lost-step", new StepValue(1), "op-lost"),
                        },
                    };
                })
                .AddJobHandler<StepValue, StepValue>("lost-step", 1, (ctx, input, _) =>
                {
                    attempts.Enqueue(ctx.Attempt);
                    return ValueTask.FromResult(input);
                }));
        await using var server = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, TimeSpan.FromSeconds(2));
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = server.BaseUri;
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterWorkflowRoute("dep-lost", new string('1', 64), "lost-flow", 1);
        await runtime.StartWorkflowAsync("tenant-lost", new ServerWorkflowStartRequest
        {
            WorkflowName = "lost-flow",
            WorkflowVersion = 1,
            Scope = "lost",
            DeploymentId = "dep-lost",
            OperationKey = "op-start",
            InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 1 }, WireOptions)),
        });
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        var finished = await runtime.AttachWorkflowAsync("tenant-lost", "lost-flow", 1, "lost", limit.Token);

        await Assert.That(finished?.Status).IsEqualTo(ServerWorkflowRunStatus.Failed);
        await Assert.That(attempts.ToArray()).IsEquivalentTo([1, 2]);

        static async ValueTask CreateCommandAsync(NpgsqlDataSource source, CancellationToken ct)
        {
            await using var live = source.CreateCommand("SELECT EXISTS (SELECT 1 FROM bifrost_server.workflow_run WHERE lease_expires_at > clock_timestamp())");
            while (await live.ExecuteScalarAsync(ct) is true)
            {
                await Task.Delay(1, ct);
            }
        }
    }

    private static async Task<RunningApp> StartSdkWorkerAsync(
        Action<BifrostHandlerSdkOptions> configureOptions,
        Action<IServiceCollection>? configureServices,
        Action<BifrostHandlerRegistry, Func<IServiceProvider>> configureHandlers)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });

        WebApplication app = null!;
        configureServices?.Invoke(builder.Services);
        builder.Services.AddBifrostHandlerSdk(
            configureOptions,
            registry => configureHandlers(registry, () => app.Services));

        app = builder.Build();
        app.MapBifrostHandlerSdk();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<RunningApp> StartServerHostAsync(string connectionString, Uri workerBaseUri, TimeSpan? stepLeaseDuration = null)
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
            opts.DefaultHandlerBaseUri = workerBaseUri;
            opts.DefaultPoolCapacity = 32;
            opts.StepLeaseDuration = stepLeaseDuration ?? StepLeaseDuration;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });

        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    /// <summary>
    /// Verifies T-03 sweeper behavior end-to-end on <see cref="ServerWorkflowRuntime"/>: with 200 healthy running runs
    /// and stalled runs across two kernel pools, one sweeper pass with small page size recovers every stalled run and
    /// restores the durable stored attempt count and effect scope on a fresh server host.
    /// </summary>
    [Test]
    public async Task SweeperRecoversStalledRunsInOnePassAcrossEveryKernelPoolWithTwoHundredHealthyRuns()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var observedAttempts = new ConcurrentDictionary<string, (int Attempt, string EffectScope)>(StringComparer.Ordinal);

        await using var workerApp = await StartSdkWorkerAsync(
            opts => opts.DeploymentName = "sweeper-multi-worker",
            null,
            (registry, _) =>
            {
                registry.AddJobHandler<StepValue, StepValue>(
                    "sweep-step-1",
                    1,
                    (ctx, input, _) =>
                    {
                        string runScope = ctx.ContinuationContext?.Scope ?? "unknown";
                        observedAttempts[runScope] = (ctx.Attempt, ctx.EffectScope);
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = ctx.ContinuationContext?.ExpectedRunRevision ?? 1,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = input.Value + 1 }, WireOptions)),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        });
                        return ValueTask.FromResult(new StepValue(input.Value + 1));
                    });
            });

        await using var serverApp = await StartServerHostAsync(db.ConnectionString, workerApp.BaseUri, TimeSpan.FromSeconds(60));
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverApp.BaseUri;
        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterWorkflowRoute("dep-sweep", ServerWorkflowRuntime.EmptyGraphDigest, "sweep-flow", 1);
        runtime.RegisterKernelPool(
            "pool-secondary",
            new WorkflowPendingLimits { Pool = 4096, PerTenant = 4096 },
            new AllocationLimits { Pool = 32, PerTenant = 32, FirstInFirstOut = true });

        string stateJson = JsonSerializer.Serialize(MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 10 }, WireOptions)), WireOptions);
        string stagedJson = ServerWorkflowRuntime.SerializeStoredStagedDispatch(
            new StagedDispatchIntentV1
            {
                JobName = "sweep-step-1",
                JobVersion = 1,
                Request = new StepValue(10),
                RequestSchemaId = "sweep.req",
                OperationKey = "op-1",
                DeadlineUtc = DateTimeOffset.UtcNow.AddHours(1).ToString("O", CultureInfo.InvariantCulture),
            });

        await using (var seedConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var seedConn = seedConnScope.Connection;
            await using (var poolCmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_allocation.pool (pool, active_count, workflow_capacity, workflow_tenant_capacity, virtual_policy)
                VALUES ('pool-secondary', 101, 4096, 4096, 'fifo:1');
                UPDATE bifrost_allocation.pool SET active_count = active_count + 101 WHERE pool = 'default';
                """,
                seedConn))
            {
                await poolCmd.ExecuteNonQueryAsync();
            }

            for (int i = 0; i < 200; i++)
            {
                string pool = i < 100 ? "default" : "pool-secondary";
                await SeedKernelRunRowAsync(seedConn, pool, "tenant-sweep", $"healthy-{i:D3}", $"eff-h-{i:D3}", stateJson, stagedJson, expired: false, priorAttempt: 0);
            }

            string stalledDefEffect = "11111111111171118111111111111111";
            string stalledSecEffect = "22222222222272228222222222222222";
            await SeedKernelRunRowAsync(seedConn, "default", "tenant-sweep", "stalled-default", stalledDefEffect, stateJson, stagedJson, expired: true, priorAttempt: 1);
            await SeedKernelRunRowAsync(seedConn, "pool-secondary", "tenant-sweep", "stalled-secondary", stalledSecEffect, stateJson, stagedJson, expired: true, priorAttempt: 2);
        }

        await runtime.RecoverInFlightWorkflowsAsync(CancellationToken.None, pageSize: 4);
        await runtime.WaitForRecoveredTasksAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(15));

        var settledDefault = await runtime.AttachWorkflowAsync("tenant-sweep", "sweep-flow", 1, "stalled-default").AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        var settledSecondary = await runtime.AttachWorkflowAsync("tenant-sweep", "sweep-flow", 1, "stalled-secondary").AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(settledDefault?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(settledSecondary?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(observedAttempts.ContainsKey("stalled-default")).IsTrue();
        await Assert.That(observedAttempts.ContainsKey("stalled-secondary")).IsTrue();
        await Assert.That(observedAttempts["stalled-default"].Attempt).IsEqualTo(3);
        await Assert.That(observedAttempts["stalled-default"].EffectScope).IsEqualTo("11111111111171118111111111111111");
        await Assert.That(observedAttempts["stalled-secondary"].Attempt).IsEqualTo(4);
        await Assert.That(observedAttempts["stalled-secondary"].EffectScope).IsEqualTo("22222222222272228222222222222222");
        await Assert.That(observedAttempts.Count).IsEqualTo(2);
    }

    /// <summary>
    /// Verifies T-03 queued kernel runs across two hosts on a constrained pool: pool and per-tenant caps hold at every
    /// sample, <c>workflow_pending</c> rows run ahead of queued kernel runs, and every queued run completes cleanly.
    /// Free one tenant-a slot first so the allocator must choose between both kinds of work. Releasing all four
    /// together would compare the arrival times of concurrent HTTP requests rather than the order of grants.
    /// </summary>
    [Test]
    public async Task TwoHostsWithQueuedKernelRunsHoldPoolAndTenantCapsAndServeWorkflowPendingFirst()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        var firstGrant = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var queuedRunsStarted = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseRest = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int initialRunningCount = 0;
        var fourInitialRunning = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var workerApp = await StartSdkWorkerAsync(
            opts => opts.DeploymentName = "queued-cap-worker",
            null,
            (registry, _) =>
            {
                registry
                    .AddJobHandler<StepValue, StepValue>(
                        "pending-job",
                        1,
                        async (_, input, ct) =>
                        {
                            firstGrant.TrySetResult("pending-job");
                            await Task.Delay(TimeSpan.FromMilliseconds(15), ct);
                            return input;
                        })
                    .AddJobHandler<StepValue, StepValue>(
                        "q-step",
                        1,
                        async (ctx, input, ct) =>
                        {
                            string scope = ctx.ContinuationContext?.Scope ?? string.Empty;
                            string node = ctx.ContinuationContext?.CurrentNode ?? string.Empty;
                            if (string.Equals(node, "step1", StringComparison.Ordinal))
                            {
                                await ObserveFirstStepAsync(scope, ct);
                            }

                            string? nextNode = node switch
                            {
                                "step1" => "step2",
                                "step2" => "step3",
                                _ => null,
                            };
                            ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = ctx.ContinuationContext?.ExpectedRunRevision ?? 1,
                                NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = input.Value + 1 }, WireOptions)),
                                NextNode = nextNode,
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = nextNode is not null
                                    ? new StagedDispatchIntentV1
                                    {
                                        JobName = "q-step",
                                        JobVersion = 1,
                                        Request = new StepValue(input.Value + 1),
                                        RequestSchemaId = "q.req",
                                        OperationKey = nextNode,
                                        DeadlineUtc = DateTimeOffset.UtcNow.AddHours(1).ToString("O", CultureInfo.InvariantCulture),
                                    }
                                    : null,
                            });
                            return new StepValue(input.Value + 1);
                        });
            });

        const int poolCap = 4;
        const int tenantCap = 2;
        int serverPendingCap = Math.Max(131_072, poolCap * 1024);

        await using var hostOne = await StartServerHostWithPoolCapacityAsync(db.ConnectionString, workerApp.BaseUri, poolCap, TimeSpan.FromSeconds(5));
        await using var hostTwo = await StartServerHostWithPoolCapacityAsync(db.ConnectionString, workerApp.BaseUri, poolCap, TimeSpan.FromSeconds(5));
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = hostOne.BaseUri;

        var runtimes = new[]
        {
            hostOne.App.Services.GetRequiredService<ServerWorkflowRuntime>(),
            hostTwo.App.Services.GetRequiredService<ServerWorkflowRuntime>(),
        };
        foreach (var rt in runtimes)
        {
            rt.QueueDeniedStarts = true;
            rt.RegisterKernelPool(
                "default",
                new WorkflowPendingLimits { Pool = serverPendingCap, PerTenant = serverPendingCap },
                new AllocationLimits { Pool = poolCap, PerTenant = tenantCap, FirstInFirstOut = true });
            rt.RegisterWorkflowRoute("dep-q", ServerWorkflowRuntime.EmptyGraphDigest, "q-flow", 1);
        }

        using var stopSampling = new CancellationTokenSource();
        var capViolations = new List<string>();
        Task sampler = Task.Run(async () =>
        {
            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand(
                """
                SELECT coalesce((SELECT active_count FROM bifrost_allocation.pool WHERE pool = 'default'), 0),
                       coalesce((SELECT max(active_count) FROM bifrost_allocation.pool_tenant_active WHERE pool = 'default'), 0),
                       (SELECT count(*)::int FROM bifrost_allocation.intent
                        WHERE pool = 'default' AND work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                          AND fast_claim AND fairness_key IS NULL),
                       (SELECT count(*)::int FROM bifrost_server.workflow_slot WHERE pool = 'default'),
                       (SELECT count(*)::int FROM bifrost_allocation.open_work WHERE pool = 'default')
                """,
                conn);
            while (!stopSampling.IsCancellationRequested)
            {
                await using (var reader = await cmd.ExecuteReaderAsync())
                {
                    await RecordCapViolationsAsync(capViolations, reader);
                }

                await Task.Delay(2);
            }
        });

        Task StartFlowAsync(ServerWorkflowRuntime rt, string tenant, string scope)
        {
            var init = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { value = 0 }, WireOptions));
            return rt.StartWorkflowAsync(
                tenant,
                new ServerWorkflowStartRequest
                {
                    WorkflowName = "q-flow",
                    WorkflowVersion = 1,
                    Scope = scope,
                    DeploymentId = "dep-q",
                    InitialState = init,
                    PrecomputedStart = new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = 0,
                        NextState = init,
                        NextNode = "step1",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        NextDispatch = new StagedDispatchIntentV1
                        {
                            JobName = "q-step",
                            JobVersion = 1,
                            Request = new StepValue(0),
                            RequestSchemaId = "q.req",
                            OperationKey = "step1",
                            DeadlineUtc = DateTimeOffset.UtcNow.AddHours(1).ToString("O", CultureInfo.InvariantCulture),
                        },
                    },
                }).AsTask();
        }

        try
        {
            await Task.WhenAll(
                StartFlowAsync(runtimes[0], "tenant-a", "hold-a1"),
                StartFlowAsync(runtimes[1], "tenant-a", "hold-a2"),
                StartFlowAsync(runtimes[0], "tenant-b", "hold-b1"),
                StartFlowAsync(runtimes[1], "tenant-b", "hold-b2"));
            await fourInitialRunning.Task.WaitAsync(TimeSpan.FromSeconds(10));

            var queuedScopes = new List<(string Tenant, string Scope)>();
            for (int i = 0; i < 12; i++)
            {
                string tenant = i % 2 == 0 ? "tenant-a" : "tenant-b";
                string scope = $"queued-{i:D2}";
                queuedScopes.Add((tenant, scope));
                await StartFlowAsync(runtimes[i % 2], tenant, scope);
            }

            using var pendingClient = CreateHttp2Client(hostOne.BaseUri, "tenant-a");
            using var pendingResp = await pendingClient.PostAsync(
                "/bifrost/v1/jobs:start-batch",
                JsonContent(new[]
                {
                    new ServerJobStartRequest
                    {
                        JobName = "pending-job",
                        JobVersion = 1,
                        OperationKey = "pending-first-1",
                        Input = new StepValue(99),
                    },
                }));
            await Assert.That(pendingResp.IsSuccessStatusCode).IsTrue();

            releaseFirst.TrySetResult();
            string first = await firstGrant.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Assert.That(first).IsEqualTo("pending-job");
            releaseRest.TrySetResult();

            var allScopes = new List<(string Tenant, string Scope)>
            {
                ("tenant-a", "hold-a1"),
                ("tenant-a", "hold-a2"),
                ("tenant-b", "hold-b1"),
                ("tenant-b", "hold-b2"),
            };
            allScopes.AddRange(queuedScopes);

            foreach (var (tenant, scope) in allScopes)
            {
                var settled = await runtimes[0].AttachWorkflowAsync(tenant, "q-flow", 1, scope).AsTask().WaitAsync(TimeSpan.FromSeconds(30));
                await Assert.That(settled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
                await Assert.That(settled?.Revision).IsEqualTo(4);
            }
        }
        finally
        {
            releaseFirst.TrySetResult();
            releaseRest.TrySetResult();
            await stopSampling.CancelAsync();
            await sampler;
        }

        await Assert.That(capViolations.Count).IsEqualTo(0).Because(string.Join("; ", capViolations.Take(10)));
        await Assert.That(queuedRunsStarted.Count).IsEqualTo(12);

        await using (var endConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString))
        {
            var endConn = endConnScope.Connection;
            await using var endCmd = new NpgsqlCommand(
                "SELECT (SELECT count(*)::int FROM bifrost_server.workflow_queue), (SELECT count(*)::int FROM bifrost_server.workflow_slot), (SELECT active_count FROM bifrost_allocation.pool WHERE pool = 'default')",
                endConn);
            await using var rdr = await endCmd.ExecuteReaderAsync();
            await Assert.That(await rdr.ReadAsync()).IsTrue();
            await Assert.That(rdr.GetInt32(0)).IsEqualTo(0);
            await Assert.That(rdr.GetInt32(1)).IsEqualTo(0);
            await Assert.That(rdr.GetInt32(2)).IsEqualTo(0);
        }

        async Task ObserveFirstStepAsync(string scope, CancellationToken cancellationToken)
        {
            if (!scope.StartsWith("hold-", StringComparison.Ordinal))
            {
                firstGrant.TrySetResult(scope);
                queuedRunsStarted.TryAdd(scope, 0);
                await Task.Delay(TimeSpan.FromMilliseconds(8), cancellationToken);
                return;
            }

            if (Interlocked.Increment(ref initialRunningCount) >= 4)
            {
                fourInitialRunning.TrySetResult(true);
            }

            var gate = string.Equals(scope, "hold-a1", StringComparison.Ordinal) ? releaseFirst : releaseRest;
            await gate.Task.WaitAsync(cancellationToken);
        }

        static async ValueTask RecordCapViolationsAsync(List<string> capViolations, NpgsqlDataReader reader)
        {
            await reader.ReadAsync();
            var row = PgRowReader.Over(reader);
            int active = row.Int32(0);
            int maxTenant = row.Int32(1);
            int carriers = row.Int32(2);
            int slots = row.Int32(3);
            int openWork = row.Int32(4);
            if (active != carriers + slots || active + openWork > poolCap || maxTenant > tenantCap)
            {
                capViolations.Add($"active={active} maxTenant={maxTenant} carriers={carriers} slots={slots} openWork={openWork}");
            }
        }
    }

    /// <summary>
    /// Verifies T-03 single-host pool lock contention freedom: 20,000 three-step kernel runs on one host complete with
    /// zero ungranted lock waits on <c>bifrost_allocation.pool</c>.
    /// </summary>
    [Test]
    [NotInParallel]
    public async Task TwentyThousandInProcessKernelRunsOnOneHostHaveZeroPoolRowLockWaits()
    {
        Skip.When(GetBaseConnectionString() is null, "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        string baseConn = GetBaseConnectionString()!;

        await using var db = await PrivateDatabase.CreateAsync(baseConn);
        await using var workerApp = await StartSdkWorkerAsync(opts => opts.DeploymentName = "inproc-20k", null, (_, _) => { });
        await using var serverApp = await StartServerHostWithPoolCapacityAsync(db.ConnectionString, workerApp.BaseUri, 128, TimeSpan.FromSeconds(60));

        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterWorkflowRoute("dep-20k", ServerWorkflowRuntime.EmptyGraphDigest, "fast-20k", 1);
        string deadlineUtc = DateTimeOffset.UtcNow.AddHours(2).ToString("O", CultureInfo.InvariantCulture);

        serverApp.App.Services.GetRequiredService<HttpStepExecutor>().InProcessHandler = static (_, cont, _) =>
        {
            JsonElement res = JsonSerializer.SerializeToElement(new StepValue(1), WireOptions);
            if (cont is null)
            {
                return (res, null);
            }

            string? nextNode = cont.CurrentNode switch
            {
                "s1" => "s2",
                "s2" => "s3",
                _ => null,
            };
            return (res, new SpeculativeContinuationV1
            {
                ExpectedRunRevision = cont.ExpectedRunRevision,
                NextState = cont.CurrentState,
                NextNode = nextNode,
                LoopIterations = cont.LoopIterations,
                NextDispatch = nextNode is not null
                    ? new StagedDispatchIntentV1
                    {
                        JobName = "noop-job",
                        JobVersion = 1,
                        Request = new StepValue(1),
                        RequestSchemaId = "fast.req",
                        OperationKey = nextNode,
                    }
                    : null,
            });
        };

        using var stopLockWatch = new CancellationTokenSource();
        int poolLockWaits = 0;
        Task watcher = Task.Run(async () =>
        {
            await using var watchConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
            var watchConn = watchConnScope.Connection;
            await using var watchCmd = new NpgsqlCommand(
                """
                SELECT count(*)::int
                FROM pg_locks AS l
                WHERE l.relation = 'bifrost_allocation.pool'::regclass
                  AND NOT l.granted
                """,
                watchConn);
            while (!stopLockWatch.IsCancellationRequested)
            {
                if (await watchCmd.ExecuteScalarAsync() is int waiting && waiting > 0)
                {
                    Interlocked.Add(ref poolLockWaits, waiting);
                }

                await Task.Delay(2);
            }
        });

        const int totalRuns = 20_000;
        var initEnvelope = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { v = 0 }, WireOptions));
        var precomputed = new SpeculativeContinuationV1
        {
            ExpectedRunRevision = 0,
            NextState = initEnvelope,
            NextNode = "s1",
            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
            NextDispatch = new StagedDispatchIntentV1
            {
                JobName = "noop-job",
                JobVersion = 1,
                Request = new StepValue(0),
                RequestSchemaId = "fast.req",
                OperationKey = "s1",
                DeadlineUtc = deadlineUtc,
            },
        };

        var workload = new ConcurrentWorkflowStarts(runtime, totalRuns);
        try
        {
            await workload.StartAsync(
                "tenant-20k",
                new ServerWorkflowStartRequest
                {
                    WorkflowName = "fast-20k",
                    Scope = string.Empty,
                    DeploymentId = "dep-20k",
                    InitialState = initEnvelope,
                    PrecomputedStart = precomputed,
                }).WaitAsync(TimeSpan.FromMinutes(2));

            await using var waitConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
            var waitConn = waitConnScope.Connection;
            await using var countCmd = new NpgsqlCommand(
                "SELECT count(*)::int FROM bifrost_server.workflow_run WHERE status = 'Succeeded' AND revision = 4",
                waitConn);
            using var drainCts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
            while (true)
            {
                int done = (int)(await countCmd.ExecuteScalarAsync(drainCts.Token))!;
                if (done >= totalRuns)
                {
                    break;
                }

                await Task.Delay(15, drainCts.Token);
            }
        }
        finally
        {
            await stopLockWatch.CancelAsync();
            await watcher;
        }

        await Assert.That(Volatile.Read(ref poolLockWaits)).IsEqualTo(0);
    }

    /// <summary>
    /// Verifies DR-3 across a 2,048-run fused kernel workflow batch with periodic recovery sweeps active:
    /// zero sequential scans on <c>bifrost_server.workflow_run</c>, no update that changes an indexed column of <c>workflow_run</c>,
    /// low-depth quiet-period lane wait bypass below <c>LaneRoundMinimumStarts</c>, and full recovery of expired
    /// carrier intents and dirty-counter-gated unadmitted checkpoints.
    /// </summary>
    /// <remarks>
    /// An update is not HOT for one of two reasons: it changes an indexed column, or its page is full. The schema decides the
    /// first one, and the load of the machine decides the second one. PostgreSQL counts the second one alone in
    /// <c>n_tup_newpage_upd</c>, so the two counts are equal when no update changes an indexed column.
    /// </remarks>
    [Test]
    [NotInParallel]
    public async Task FusedTwoThousandFortyEightRunBatchWithPeriodicSweepsHasZeroWorkflowRunSeqScansPreservesHotUpdatesAndRecoversCarriersAndDirtyCheckpoints()
    {
        await using var db = await PrivateDatabase.CreateAsync(ServerPerformanceDatabase.GetConnectionString());
        int carrierAndUnadmittedRuns = 0;
        await using var workerApp = await StartSdkWorkerAsync(
            opts => opts.DeploymentName = "dep-dr3-worker",
            null,
            (registry, _) =>
            {
                registry.AddJobHandler<StepValue, StepValue>("dr3-job", 1, (ctx, input, _) =>
                {
                    Interlocked.Increment(ref carrierAndUnadmittedRuns);
                    string? nextNode = ctx.ContinuationContext?.CurrentNode switch
                    {
                        "s1" => "s2",
                        "s2" => "s3",
                        _ => null,
                    };
                    if (ctx.ContinuationContext is { } cont)
                    {
                        ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = cont.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { v = input.Value + 1 }, WireOptions)),
                            NextNode = nextNode,
                            LoopIterations = cont.LoopIterations,
                            NextDispatch = nextNode is not null ? MakeDispatch("dr3-job", new StepValue(input.Value + 1), nextNode) : null,
                        });
                    }

                    return ValueTask.FromResult(new StepValue(input.Value + 1));
                });
            });

        var initEnvelope = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { v = 0 }, WireOptions));
        var unpooledStatsBuilder = new NpgsqlConnectionStringBuilder(db.ConnectionString) { Pooling = false };
        await using (var migrationSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(unpooledStatsBuilder.ConnectionString))
        {
            await ServerWorkflowRuntime.InitializeStorageAsync(
                migrationSource,
                CancellationToken.None,
                "default",
                131_072,
                131_072);
        }

        await using var statsConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(unpooledStatsBuilder.ConnectionString);
        var statsConn = statsConnScope.Connection;

        var serverApp = await StartServerHostWithPoolCapacityAsync(
            db.ConnectionString,
            workerApp.BaseUri,
            128,
            TimeSpan.FromMilliseconds(350));
        bool serverDisposed = false;
        try
        {
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = serverApp.BaseUri;

        var runtime = serverApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var executor = serverApp.App.Services.GetRequiredService<HttpStepExecutor>();
        var dispatcher = serverApp.App.Services.GetRequiredKeyedService<PostgresWorkDispatcher>("default");
        runtime.RegisterWorkflowRoute("dep-dr3", ServerWorkflowRuntime.EmptyGraphDigest, "fast-dr3", 1);
        string deadlineUtc = DateTimeOffset.UtcNow.AddHours(2).ToString("O", CultureInfo.InvariantCulture);

        const int warmupRuns = 32;
        const int measuredRuns = 2_048;
        var workload = new ConcurrentWorkflowStarts(runtime, measuredRuns, warmupRuns);

        executor.InProcessHandler = (_, cont, _) =>
        {
            JsonElement res = JsonSerializer.SerializeToElement(new StepValue(1), WireOptions);
            if (cont is null)
            {
                return (res, null);
            }

            string? nextNode = cont.CurrentNode switch
            {
                "s1" => "s2",
                "s2" => "s3",
                _ => null,
            };
            workload.RecordTransition(nextNode);

            return (res, new SpeculativeContinuationV1
            {
                ExpectedRunRevision = cont.ExpectedRunRevision,
                NextState = cont.CurrentState,
                NextNode = nextNode,
                LoopIterations = cont.LoopIterations,
                NextDispatch = nextNode is not null
                    ? new StagedDispatchIntentV1
                    {
                        JobName = "dr3-job",
                        JobVersion = 1,
                        Request = new StepValue(1),
                        RequestSchemaId = "fast.req",
                        OperationKey = nextNode,
                        DeadlineUtc = deadlineUtc,
                    }
                    : null,
            });
        };

        var precomputed = new SpeculativeContinuationV1
        {
            ExpectedRunRevision = 0,
            NextState = initEnvelope,
            NextNode = "s1",
            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
            NextDispatch = new StagedDispatchIntentV1
            {
                JobName = "dr3-job",
                JobVersion = 1,
                Request = new StepValue(0),
                RequestSchemaId = "fast.req",
                OperationKey = "s1",
                DeadlineUtc = deadlineUtc,
            },
        };

        for (int w = 0; w < warmupRuns; w++)
        {
            await runtime.StartWorkflowAsync(
                "tenant-dr3",
                new ServerWorkflowStartRequest
                {
                    WorkflowName = "fast-dr3",
                    WorkflowVersion = 1,
                    Scope = $"warm-{w}",
                    DeploymentId = "dep-dr3",
                    InitialState = initEnvelope,
                    PrecomputedStart = precomputed,
                });
        }

        await WaitForDispatcherCompletedCountAsync(dispatcher, warmupRuns * 3L, TimeSpan.FromSeconds(15));
        await WaitForZeroActiveSlotsAsync(statsConn, TimeSpan.FromSeconds(15));
        await using (var analyzeWarmup = new NpgsqlCommand("ANALYZE bifrost_server.workflow_run", statsConn))
        {
            await analyzeWarmup.ExecuteNonQueryAsync();
        }

        using var periodicSweepCts = new CancellationTokenSource();
        await runtime.RecoverInFlightWorkflowsAsync(periodicSweepCts.Token);
        serverApp.App.Services.GetRequiredService<NpgsqlDataSource>().Clear();
        WorkflowConnectionScope.ClearPool(db.ConnectionString);

        var (seqBefore, updBefore, hotBefore, newPageBefore) = await ServerPerformanceDatabase.AwaitMeasuredRunStatsAsync(statsConn, warmupRuns * 3L);
        string? hotEvidence = Environment.GetEnvironmentVariable("BIFROST_QUALIFICATION_HOT");
        long walBefore = hotEvidence is not null ? await ReadWalPositionAsync(statsConn) : 0;

        Task sweeperLoop = Task.Run(() => workload.SweepAsync(TimeProvider.System, periodicSweepCts.Token));
        try
        {
            await workload.StartAsync(
                "tenant-dr3",
                new ServerWorkflowStartRequest
                {
                    WorkflowName = "fast-dr3",
                    Scope = string.Empty,
                    DeploymentId = "dep-dr3",
                    InitialState = initEnvelope,
                    PrecomputedStart = precomputed,
                },
                requireOverlappingSweep: true).WaitAsync(TimeSpan.FromSeconds(60));
            await workload.WaitForTerminalsAsync(TimeSpan.FromSeconds(60));
            await WaitForDispatcherCompletedCountAsync(dispatcher, (warmupRuns + measuredRuns) * 3L, TimeSpan.FromSeconds(30));
            await WaitForZeroActiveSlotsAsync(statsConn, TimeSpan.FromSeconds(15));
            await runtime.RecoverInFlightWorkflowsAsync(periodicSweepCts.Token);
        }
        finally
        {
            await periodicSweepCts.CancelAsync();
            await sweeperLoop;
        }

        var (seqAfter, updAfter, hotAfter, newPageAfter) = await ServerPerformanceDatabase.ReadWorkflowRunTableStatsAsync(statsConn);
        long seqDelta = seqAfter - seqBefore;
        long updDelta = updAfter - updBefore;
        long hotDelta = hotAfter - hotBefore;
        long newPageDelta = newPageAfter - newPageBefore;

        if (hotEvidence is not null)
        {
            long walBytes = await ReadWalPositionAsync(statsConn) - walBefore;
            serverApp.App.Services.GetRequiredService<NpgsqlDataSource>().Clear();
            WorkflowConnectionScope.ClearPool(db.ConnectionString);
            var settled = await ServerPerformanceDatabase.AwaitMeasuredRunStatsAsync(statsConn, updBefore + (measuredRuns * 3L));
            long updated = settled.TupUpd - updBefore;
            long hot = settled.TupHotUpd - hotBefore;
            var sample = new
            {
                Revision = Environment.GetEnvironmentVariable("BIFROST_REVISION"),
                Measured = measuredRuns,
                Sweeps = workload.OverlappingSweeps,
                WalBytes = walBytes,
                Intermediate = new { SequenceScans = seqDelta, Updates = updDelta, Hot = hotDelta, NewPage = newPageDelta },
                Flushed = new { SequenceScans = settled.SeqScan - seqBefore, Updates = updated, Hot = hot, NewPage = settled.TupNewPageUpd - newPageBefore },
                FloorMet = updated >= measuredRuns * 3L && hot * 100L >= updated * 99L,
            };
            string detail = JsonSerializer.Serialize(sample);
            await File.WriteAllTextAsync(hotEvidence, detail);
            Console.WriteLine(detail);
            await Assert.That(sample.Flushed.SequenceScans).IsEqualTo(0L);
            await Assert.That(sample.Flushed.Updates - sample.Flushed.Hot).IsEqualTo(sample.Flushed.NewPage);
            await Assert.That(sample.FloorMet).IsTrue().Because("the release floor is 99 percent HOT before the unary probe");
        }

        await Assert.That(workload.OverlappingSweeps).IsGreaterThanOrEqualTo(1);
        await Assert.That(seqDelta).IsEqualTo(0L);
        await Assert.That(updDelta - hotDelta).IsEqualTo(newPageDelta).Because("no update changes an indexed column");

        int previousQuietUs = ServerWorkflowRuntime.LanePaceQuietMicroseconds;
        int previousCapUs = ServerWorkflowRuntime.LanePaceCapMicroseconds;
        int previousRoundMin = ServerWorkflowRuntime.LaneRoundMinimumStarts;
        try
        {
            ServerWorkflowRuntime.LanePaceQuietMicroseconds = 300_000;
            ServerWorkflowRuntime.LanePaceCapMicroseconds = 600_000;
            ServerWorkflowRuntime.LaneRoundMinimumStarts = 4;

            long unaryStartTicks = Stopwatch.GetTimestamp();
            await runtime.StartWorkflowAsync(
                "tenant-dr3",
                new ServerWorkflowStartRequest
                {
                    WorkflowName = "fast-dr3",
                    WorkflowVersion = 1,
                    Scope = "unary-low-depth",
                    DeploymentId = "dep-dr3",
                    InitialState = initEnvelope,
                    PrecomputedStart = precomputed,
                });
            var unaryDone = await runtime.AttachWorkflowAsync("tenant-dr3", "fast-dr3", 1, "unary-low-depth")
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            TimeSpan unaryElapsed = Stopwatch.GetElapsedTime(unaryStartTicks);

            await Assert.That(unaryDone?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(unaryElapsed).IsLessThan(TimeSpan.FromMilliseconds(550));
        }
        finally
        {
            ServerWorkflowRuntime.LanePaceQuietMicroseconds = previousQuietUs;
            ServerWorkflowRuntime.LanePaceCapMicroseconds = previousCapUs;
            ServerWorkflowRuntime.LaneRoundMinimumStarts = previousRoundMin;
        }

        var (seqAfterUnary, _, _, _) = await ServerPerformanceDatabase.ReadWorkflowRunTableStatsAsync(statsConn);

        serverDisposed = true;
        await serverApp.DisposeAsync();
        WorkflowConnectionScope.ClearPool(db.ConnectionString);

        var (seqFlushed, updFlushed, hotFlushed, newPageFlushed) = await ServerPerformanceDatabase.AwaitMeasuredRunStatsAsync(statsConn, updBefore + (measuredRuns * 3L));
        long totalUpdDelta = updFlushed - updBefore;
        long totalHotDelta = hotFlushed - hotBefore;
        long totalNewPageDelta = newPageFlushed - newPageBefore;

        await Assert.That(seqFlushed - seqBefore)
            .IsEqualTo(0L)
            .Because($"seqBefore={seqBefore}, seqAfter={seqAfter}, seqAfterUnary={seqAfterUnary}, seqFlushed={seqFlushed}, sweeps={workload.OverlappingSweeps}, updDelta={totalUpdDelta}, hotDelta={totalHotDelta}, newPageDelta={totalNewPageDelta}");
        await Assert.That(totalUpdDelta).IsGreaterThanOrEqualTo(measuredRuns * 3L);
        await Assert.That(totalUpdDelta - totalHotDelta).IsEqualTo(totalNewPageDelta).Because("no update changes an indexed column");
        }
        finally
        {
            if (!serverDisposed)
            {
                await serverApp.DisposeAsync();
            }
        }

        await using var recoveryServerApp = await StartServerHostWithPoolCapacityAsync(
            db.ConnectionString,
            workerApp.BaseUri,
            32,
            TimeSpan.FromSeconds(2));
        workerApp.App.Services.GetRequiredService<BifrostHandlerSdkOptions>().ServerBaseUri = recoveryServerApp.BaseUri;
        var recoveryRuntime = recoveryServerApp.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        recoveryRuntime.RegisterWorkflowRoute("dep-dr3", ServerWorkflowRuntime.EmptyGraphDigest, "fast-dr3", 1);

        using (var initSweepCts = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
        {
            await recoveryRuntime.RecoverInFlightWorkflowsAsync(initSweepCts.Token);
        }

        Guid carrierRunId = Guid.CreateVersion7();
        Guid carrierInvId = Guid.CreateVersion7();
        Guid carrierWorkId = Guid.CreateVersion7();
        Guid carrierLeaseId = Guid.CreateVersion7();
        string stateJson = JsonSerializer.Serialize(initEnvelope, WireOptions);
        string stagedS2Json = ServerWorkflowRuntime.SerializeStoredStagedDispatch(MakeDispatch("dr3-job", new StepValue(10), "s2"));
        string carrierPayloadJson = JsonSerializer.Serialize(
            new
            {
                kind = "workflow-step",
                deploymentId = "dep-dr3",
                graphDigest = ServerWorkflowRuntime.EmptyGraphDigest,
                workflowName = "fast-dr3",
                workflowVersion = 1,
                workflowScope = "expired-carrier-run",
                generation = 1,
                jobName = "dr3-job",
                jobVersion = 1,
                operationKey = "s2",
                effectScope = "33333333333373338333333333333333",
                input = new { value = 10 },
                continuationContext = new
                {
                    workflowName = "fast-dr3",
                    workflowVersion = 1,
                    scope = "expired-carrier-run",
                    deploymentId = "dep-dr3",
                    graphDigest = ServerWorkflowRuntime.EmptyGraphDigest,
                    currentNode = "s2",
                    expectedRunRevision = 1,
                    currentState = initEnvelope,
                    loopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                },
            },
            WireOptions);

        await using (var seedGen = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ('tenant-dr3', 'wf:fast-dr3@1:expired-carrier-run', 1)
            ON CONFLICT DO NOTHING
            """,
            statsConn))
        {
            await seedGen.ExecuteNonQueryAsync();
        }

        await using (var seedCarrier = new NpgsqlCommand(
            """
            WITH ins_run AS (
                INSERT INTO bifrost_server.workflow_run (
                    tenant, workflow_name, workflow_version, scope, run_id,
                    deployment_id, graph_digest, generation, revision, status, current_node,
                    operation_key, current_effect_scope, staged_dispatch, active_work_id,
                    started_at, updated_at
                )
                VALUES (
                    'tenant-dr3', 'fast-dr3', 1, 'expired-carrier-run', $1,
                    'dep-dr3', $2, 1, 1, 'Running', 's2',
                    'expired-carrier-run', '33333333333373338333333333333333', $3, $5,
                    clock_timestamp() - interval '5 seconds', clock_timestamp() - interval '5 seconds'
                )
            ),
            ins_cp AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch)
                VALUES ($1, 1, 1, 's2', '33333333333373338333333333333333', $4, '{}', $3)
            ),
            ins_intent AS (
                INSERT INTO bifrost_allocation.intent (
                    tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                    deadline, work_id, admitted_at, lease_id, lease_expires_at, fast_claim, ever_leased
                )
                VALUES (
                    'tenant-dr3', $6, 'wf:fast-dr3@1:expired-carrier-run', 1, 'default', 's2', sha256('dr3-c'::bytea), $7,
                    clock_timestamp() + interval '1 hour', $5, clock_timestamp() - interval '5 seconds',
                    $8, clock_timestamp() - interval '2 seconds', false, true
                )
            ),
            ins_open AS (
                INSERT INTO bifrost_allocation.open_work (pool, tenant, work_id, invocation_id)
                VALUES ('default', 'tenant-dr3', $5, $6)
            ),
            upd_pool AS (
                UPDATE bifrost_allocation.pool SET active_count = active_count + 1 WHERE pool = 'default'
            )
            INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
            VALUES ('default', 'tenant-dr3', 1)
            ON CONFLICT (pool, tenant) DO UPDATE SET active_count = bifrost_allocation.pool_tenant_active.active_count + 1
            """,
            statsConn))
        {
            PgParamBuilder.For(seedCarrier.Parameters)
                .Uuid(carrierRunId)
                .Text(ServerWorkflowRuntime.EmptyGraphDigest)
                .Text(stagedS2Json)
                .Text(stateJson)
                .Uuid(carrierWorkId)
                .Uuid(carrierInvId)
                .Text(carrierPayloadJson)
                .Uuid(carrierLeaseId);
            await seedCarrier.ExecuteNonQueryAsync();
        }

        using var recoverySweepCts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        await recoveryRuntime.RecoverInFlightWorkflowsAsync(recoverySweepCts.Token);
        await recoveryRuntime.WaitForRecoveredTasksAsync(recoverySweepCts.Token);
        var recoveredCarrier = await recoveryRuntime.AttachWorkflowAsync("tenant-dr3", "fast-dr3", 1, "expired-carrier-run")
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(recoveredCarrier?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);

        var restartedCarrier = await recoveryRuntime.RestartWorkflowAsync(
            "tenant-dr3",
            "fast-dr3",
            1,
            "expired-carrier-run",
            new ServerWorkflowRestartRequest
            {
                FromNode = "s2",
            });
        var restartedSettled = await recoveryRuntime.AttachWorkflowAsync("tenant-dr3", "fast-dr3", 1, "expired-carrier-run")
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(10));
        await Assert.That(restartedSettled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(restartedSettled?.Generation).IsEqualTo(restartedCarrier.Generation);

        Guid unadmittedRunId = Guid.CreateVersion7();
        await using (var seedUnadmitted = new NpgsqlCommand(
            """
            WITH ins_run AS (
                INSERT INTO bifrost_server.workflow_run (
                    tenant, workflow_name, workflow_version, scope, run_id,
                    deployment_id, graph_digest, generation, revision, status, current_node,
                    operation_key, current_effect_scope, staged_dispatch,
                    started_at, updated_at
                )
                VALUES (
                    'tenant-dr3', 'fast-dr3', 1, 'dirty-unadmitted-run', $1,
                    'dep-dr3', $2, 1, 1, 'Running', 's2',
                    'dirty-unadmitted-run', '44444444444474448444444444444444', $3,
                    clock_timestamp() - interval '5 seconds', clock_timestamp() - interval '5 seconds'
                )
            )
            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch)
            VALUES ($1, 1, 1, 's2', '44444444444474448444444444444444', $4, '{}', $3)
            """,
            statsConn))
        {
            PgParamBuilder.For(seedUnadmitted.Parameters)
                .Uuid(unadmittedRunId)
                .Text(ServerWorkflowRuntime.EmptyGraphDigest)
                .Text(stagedS2Json)
                .Text(stateJson);
            await seedUnadmitted.ExecuteNonQueryAsync();
        }

        await recoveryRuntime.RecoverInFlightWorkflowsAsync(recoverySweepCts.Token);
        var recoveredUnadmitted = await recoveryRuntime.AttachWorkflowAsync("tenant-dr3", "fast-dr3", 1, "dirty-unadmitted-run")
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(10));

        await Assert.That(recoveredUnadmitted?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(Volatile.Read(ref carrierAndUnadmittedRuns)).IsGreaterThanOrEqualTo(4);
    }

    private static async Task WaitForDispatcherCompletedCountAsync(
        PostgresWorkDispatcher dispatcher,
        long targetCount,
        TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        _ = await ServerWorkflowRuntime.WaitForDispatcherCompletedCountAsync(dispatcher, targetCount, cts.Token);
    }

    private static async Task WaitForZeroActiveSlotsAsync(NpgsqlConnection conn, TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        await using var cmd = new NpgsqlCommand("SELECT count(*)::int FROM bifrost_server.workflow_slot", conn);
        while (true)
        {
            int active = (int)(await cmd.ExecuteScalarAsync(cts.Token))!;
            if (active == 0)
            {
                return;
            }

            await Task.Delay(10, cts.Token);
        }
    }

    private static async Task<long> ReadWalPositionAsync(NpgsqlConnection connection)
    {
        await using var query = new NpgsqlCommand("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint", connection);
        return Convert.ToInt64(await query.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
    }

    private static async Task SeedKernelRunRowAsync(
        NpgsqlConnection conn,
        string pool,
        string tenant,
        string scope,
        string effectScope,
        string stateJson,
        string stagedJson,
        bool expired,
        int priorAttempt)
    {
        Guid runId = Guid.CreateVersion7();
        Guid workId = Guid.CreateVersion7();
        Guid invId = Guid.CreateVersion7();
        Guid leaseId = Guid.CreateVersion7();
        await using var cmd = new NpgsqlCommand(
            """
            WITH ins_gen AS (
                INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                VALUES ($1, 'wf:sweep-flow@1:' || $2, 1)
                ON CONFLICT DO NOTHING
            ),
            ins_run AS (
                INSERT INTO bifrost_server.workflow_run (
                    tenant, workflow_name, workflow_version, scope, run_id,
                    deployment_id, graph_digest, generation, revision, status, current_node,
                    operation_key, current_effect_scope, staged_dispatch, active_work_id,
                    started_at, updated_at, lease_id, lease_expires_at, attempt
                )
                VALUES (
                    $1, 'sweep-flow', 1, $2, $3,
                    'dep-sweep', $4, 1, 1, 'Running', 'step-1',
                    $2, $6, $7, $8,
                    clock_timestamp(), clock_timestamp(), $9,
                    CASE WHEN $13 THEN clock_timestamp() - interval '5 seconds' ELSE clock_timestamp() + interval '10 minutes' END,
                    $10
                )
            ),
            ins_cp AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch)
                VALUES ($3, 1, 1, 'step-1', $6, $5, '{}', $7)
            )
            INSERT INTO bifrost_server.workflow_slot (
                tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at
            )
            VALUES ($1, $8, $11, $12, 'sweep-flow', 1, $2, clock_timestamp())
            """,
            conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(scope)
            .Uuid(runId)
            .Text(ServerWorkflowRuntime.EmptyGraphDigest)
            .Text(stateJson)
            .Text(effectScope)
            .Text(stagedJson)
            .Uuid(workId)
            .Uuid(leaseId)
            .Int(priorAttempt)
            .Uuid(invId)
            .Text(pool)
            .Bool(expired);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<RunningApp> StartServerHostWithPoolCapacityAsync(
        string connectionString,
        Uri workerBaseUri,
        int poolCapacity,
        TimeSpan stepLeaseDuration)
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
            opts.DefaultHandlerBaseUri = workerBaseUri;
            opts.DefaultPoolCapacity = poolCapacity;
            opts.StepLeaseDuration = stepLeaseDuration;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });

        var app = builder.Build();
        app.MapBifrostServer();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private sealed record StepValue(int Value);

    private sealed record RunningApp(WebApplication App, Uri BaseUri) : IAsyncDisposable
    {
        private int disposed;

        public ShutdownMode ShutdownMode { get; set; } = ShutdownMode.GracefulBounded;

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref this.disposed, 1) != 0)
            {
                return;
            }

            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(this.App, this.ShutdownMode);
            await this.App.DisposeAsync();
        }
    }

    private sealed class PrivateDatabase : IAsyncDisposable
    {
        private readonly PostgresTestTemplateDatabase.LeasedTestDatabase leased;

        private PrivateDatabase(PostgresTestTemplateDatabase.LeasedTestDatabase leased)
        {
            this.leased = leased;
        }

        public string ConnectionString => this.leased.ConnectionString;

        public static async Task<PrivateDatabase> CreateAsync(string baseConnectionString)
        {
            var leased = await ServerTemplateDatabase.LeaseMigratedAsync(
                baseConnectionString,
                "bifrost_rec");
            return new PrivateDatabase(leased);
        }

        public ValueTask DisposeAsync() => this.leased.DisposeAsync();
    }
}
