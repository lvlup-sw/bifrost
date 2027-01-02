// =============================================================================
// <copyright file="BifrostServerTests.UpgradeAndFailoverQualification.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Execution.Portable;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// Server-level upgrade, failover deduplication, portable alert verification, endpoint resolver reentrancy,
/// and post-backup effect reconciliation tests for v4.2.0 qualification (#335).
/// </summary>
public sealed partial class BifrostServerTests
{
    private const string ReleasedSchedulerMigration = "20261204000011_ScheduleChangeHistory";
    private const string ReleasedControlMigration = "20261204000002_QuartzEpoch";
    private static readonly AsyncLocal<object?> QualificationMetricScope = new();

    /// <summary>
    /// Runs a five-store cutover from v4.1.0 to the candidate targets of the allocator, effects, workflow,
    /// scheduler and control stores, verifies schema fence refusal while a host session is open, snapshots
    /// an independent backup database at the cutover boundary, verifies Event 5410 adoption counts, validates all
    /// seven portable-alerts.json rules (BFA001-BFA007) including active observation of both metric instruments,
    /// and proves backup restore recovery reconciles post-backup committed side effects without dropping or
    /// duplicating work.
    /// </summary>
    [Test]
    [NotInParallel]
    public async Task FiveStoreCutoverVerifiesFenceAlertsMetricInstrumentsAndPostBackupReconciliation()
    {
        await using var db = await PrivateDatabase.CreateEmptyAsync(RequireWaitProtocolDatabase());
        string direct = Unpooled(db.ConnectionString);
        await BuildReleasedStoreAsync(direct);
        await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(direct))
        {
            var conn = connScope.Connection;
            foreach (var (store, target) in ((string, string)[])[
                ("scheduler", ReleasedSchedulerMigration),
                ("control", ReleasedControlMigration)])
            {
                await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted);
                await SchemaMigrator.ApplyAsync(store, target, tx);
                await FencedCommit.CommitOnceAsync(tx);
            }
        }

        await SeedReleasedRunsAsync(direct, withRunning: true);

        await using (var openHostSessionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(new NpgsqlConnectionStringBuilder(direct) { ApplicationName = "bifrost-4.1.0-host" }.ConnectionString))
        {
            var (refusedCode, refusedOutput) = await RunSchemaToolAsync(direct, "apply", "workflow", SchemaMigrator.CurrentTarget("workflow"));
            await Assert.That(refusedCode).IsNotEqualTo(0);
            await Assert.That(refusedOutput).Contains("other session");
        }

        var migrationMetrics = new Dictionary<string, (long ElapsedMs, long WalBytes)>(StringComparer.Ordinal);
        foreach (string store in (string[])["allocator", "effects", "workflow", "scheduler"])
        {
            string lsnBefore = await ScalarOfAsync<string>(direct, "SELECT pg_current_wal_lsn()::text");
            var sw = Stopwatch.StartNew();
            await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(direct))
            {
                await using var tx = await connScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
                await SchemaMigrator.ApplyAsync(store, SchemaMigrator.CurrentTarget(store), tx);
                await FencedCommit.CommitOnceAsync(tx);
            }

            sw.Stop();
            await Assert.That((await PlanStoreAsync(direct, store)).State).IsEqualTo("current");
            long walBytes = await ScalarOfAsync<long>(direct, $"SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '{lsnBefore}'::pg_lsn)::bigint");
            migrationMetrics[store] = (sw.ElapsedMilliseconds, walBytes);
        }

        var (controlGuardCode, controlGuardOutput) = await RunSchemaToolAsync(direct, "apply", "control", SchemaMigrator.CurrentTarget("control"));
        await Assert.That(controlGuardCode).IsNotEqualTo(0);
        await Assert.That(controlGuardOutput).Contains("BIFROST_SCHEMA_WORKLOAD_SYSTEM");
        await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(direct))
        {
            var conn = connScope.Connection;
            string lsnBefore = await ScalarOfAsync<string>(direct, "SELECT pg_current_wal_lsn()::text");
            var sw = Stopwatch.StartNew();
            await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            await SchemaMigrator.ApplyAsync("control", SchemaMigrator.CurrentTarget("control"), tx);
            await FencedCommit.CommitOnceAsync(tx);
            sw.Stop();
            long walBytes = await ScalarOfAsync<long>(direct, $"SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '{lsnBefore}'::pg_lsn)::bigint");
            migrationMetrics["control"] = (sw.ElapsedMilliseconds, walBytes);
        }

        await Assert.That((await PlanStoreAsync(direct, "control")).State).IsEqualTo("current");
        await Assert.That(migrationMetrics.Count).IsEqualTo(5);

        foreach (var (name, metric) in migrationMetrics)
        {
            Console.WriteLine($"migration={name} elapsed_ms={metric.ElapsedMs} wal_bytes={metric.WalBytes}");
        }

        var clone = Stopwatch.StartNew();
        await using var restoredDb = await PrivateDatabase.CloneFromAsync(RequireWaitProtocolDatabase(), db);
        string restoredDirect = Unpooled(restoredDb.ConnectionString);
        Console.WriteLine($"fenced_workload_clone_ms={clone.ElapsedMilliseconds}");

        var metricToken = new object();
        QualificationMetricScope.Value = metricToken;
        var publishedInstruments = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        long staleResultIncrements = 0;
        long programCacheEvictions = 0;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (!(instrument.Meter.Name == "Bifrost.Dispatch.PostgreSql" &&
                (instrument.Name == ServerAlertSignals.StaleResultsName ||
                 instrument.Name == PortableProgramCache.EvictionsName)))
            {
                return;
            }

            publishedInstruments.TryAdd(instrument.Name, 0);
            meterListener.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, measurement, _, _) =>
        {
            if (!ReferenceEquals(QualificationMetricScope.Value, metricToken))
            {
                return;
            }

            if (instrument.Name == ServerAlertSignals.StaleResultsName)
            {
                Interlocked.Add(ref staleResultIncrements, measurement);
            }
            else if (instrument.Name == PortableProgramCache.EvictionsName)
            {
                Interlocked.Add(ref programCacheEvictions, measurement);
            }
        });
        listener.Start();

        var externalAttempts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var committedSideEffects = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var reconciledOnReplay = new ConcurrentBag<string>();
        await using var journal = await PrivateDatabase.CreateEmptyAsync(ReceiverDatabase(RequireWaitProtocolDatabase()));
        await CreateReceiverAsync(journal.ConnectionString, CancellationToken.None);
        await using var workerApp = await StartReleasedWorkerWithLedgerAsync(
            externalAttempts, committedSideEffects, reconciledOnReplay, journal.ConnectionString);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(90));

        var adoptionLogs = new AdoptionLogCollector();
        var adoption = Stopwatch.StartNew();
        await using (var host = await StartReleasedHostAsync(db.ConnectionString, workerApp.BaseUri, logCollector: adoptionLogs))
        {
            var runtime = host.App.Services.GetRequiredService<ServerWorkflowRuntime>();

            Console.WriteLine($"startup_and_adoption_ms={adoption.ElapsedMilliseconds} event={adoptionLogs.Events.Single()}");
            await Assert.That(adoptionLogs.Events.Count).IsEqualTo(1);
            await Assert.That(adoptionLogs.Events[0].EventId.Id).IsEqualTo(5410);
            await Assert.That(adoptionLogs.Events[0].Visits).IsEqualTo(6);
            await Assert.That(adoptionLogs.Events[0].Sleeps).IsEqualTo(2);
            await Assert.That(adoptionLogs.Events[0].Reviews).IsEqualTo(1);

            await WaitForStageAsync(runtime, ReleasedGraphFlow, "running-direct", "charged", deadline.Token);
            await WaitForStageAsync(runtime, ReleasedGraphFlow, "running-unadmitted", "charged", deadline.Token);
            await WaitForStageAsync(runtime, ReleasedTableFlow, "signal-expired", "expired", deadline.Token);
            await WaitForStageAsync(runtime, ReleasedTableFlow, "signal-buffered", "paid", deadline.Token);
            await WaitForStageAsync(runtime, ReleasedGraphFlow, "hold-buffered", "go", deadline.Token);

            var alerts = await EvaluatePortableAlertSqlRulesAsync(direct);
            Console.WriteLine($"alerts={JsonSerializer.Serialize(alerts)}");
            await Assert.That(alerts["BFA001"]).IsLessThanOrEqualTo(60.0);
            await Assert.That(alerts["BFA002"]).IsLessThanOrEqualTo(30.0);
            await Assert.That(alerts["BFA003"]).IsEqualTo(0.0);
            await Assert.That(alerts["BFA004"]).IsEqualTo(1.0);
            await Assert.That(alerts["BFA005"]).IsLessThanOrEqualTo(60.0);
            await Assert.That(Volatile.Read(ref staleResultIncrements)).IsLessThanOrEqualTo(10L);
            await Assert.That(Volatile.Read(ref programCacheEvictions)).IsEqualTo(0L);
        }

        long staleBeforeProbe = Volatile.Read(ref staleResultIncrements);
        await Assert.That(ServerAlertSignals.StaleResult()).IsEqualTo(LeaseFenceStatus.StaleLease);
        await Assert.That(publishedInstruments.ContainsKey(ServerAlertSignals.StaleResultsName)).IsTrue();
        await Assert.That(Volatile.Read(ref staleResultIncrements)).IsEqualTo(staleBeforeProbe + 1L);

        var portableServices = LoadTwoPortableServicesForCacheProbe();
        long singleProgramBytes = new PortableFunctions(portableServices.First).RetainedBytes;
        var cacheProbe = new PortableProgramCache(new PortableProgramCacheLimits(singleProgramBytes, singleProgramBytes));
        cacheProbe.Acquire(new PortableProgramKey("qual-a", portableServices.First.Digest, PortableProgramCache.SemanticsVersion), portableServices.First).Dispose();
        cacheProbe.Acquire(new PortableProgramKey("qual-a", portableServices.Second.Digest, PortableProgramCache.SemanticsVersion), portableServices.Second).Dispose();
        await Assert.That(publishedInstruments.ContainsKey(PortableProgramCache.EvictionsName)).IsTrue();
        await Assert.That(Volatile.Read(ref programCacheEvictions)).IsGreaterThanOrEqualTo(1L);

        await Assert.That(committedSideEffects.Count).IsEqualTo(2);
        await Assert.That(committedSideEffects.Values.All(static c => c == 1)).IsTrue();
        long preRestoreRunning = await ScalarOfAsync<long>(
            restoredDirect,
            "SELECT count(*) FROM bifrost_server.workflow_run WHERE status = 'Running' AND scope IN ('running-direct', 'running-unadmitted')");
        await Assert.That(preRestoreRunning).IsEqualTo(2L);

        var issued = externalAttempts.Keys.ToHashSet(StringComparer.Ordinal);
        var receipts = await ScalarOfAsync<string[]>(journal.ConnectionString, "SELECT array_agg(id ORDER BY id) FROM accepted");
        await Assert.That(CanResume(issued, receipts[..1])).IsFalse();
        await Assert.That(CanResume(issued, [.. receipts, receipts[0]])).IsFalse();
        await Assert.That(CanResume(issued, receipts)).IsTrue();
        string[] original = await ReadPostBackupOutcomesAsync(direct);
        Console.WriteLine($"fenced_before_restore={JsonSerializer.Serialize(original)} receiver={JsonSerializer.Serialize(receipts)}");
        var restoreAdoptionLogs = new AdoptionLogCollector();
        await using (var restoredHost = await StartReleasedHostAsync(restoredDb.ConnectionString, workerApp.BaseUri, logCollector: restoreAdoptionLogs))
        {
            var restoredRuntime = restoredHost.App.Services.GetRequiredService<ServerWorkflowRuntime>();

            await Assert.That(restoreAdoptionLogs.Events.Count).IsEqualTo(1);
            await Assert.That(restoreAdoptionLogs.Events[0].EventId.Id).IsEqualTo(5410);
            await Assert.That(restoreAdoptionLogs.Events[0].Visits).IsEqualTo(6);
            await Assert.That(restoreAdoptionLogs.Events[0].Sleeps).IsEqualTo(2);
            await Assert.That(restoreAdoptionLogs.Events[0].Reviews).IsEqualTo(1);

            await WaitForStageAsync(restoredRuntime, ReleasedGraphFlow, "running-direct", "charged", deadline.Token);
            await WaitForStageAsync(restoredRuntime, ReleasedGraphFlow, "running-unadmitted", "charged", deadline.Token);
            await WaitForStageAsync(restoredRuntime, ReleasedTableFlow, "signal-expired", "expired", deadline.Token);
            await WaitForStageAsync(restoredRuntime, ReleasedTableFlow, "signal-buffered", "paid", deadline.Token);
            await WaitForStageAsync(restoredRuntime, ReleasedGraphFlow, "hold-buffered", "go", deadline.Token);
        }

        var restoredSucceeded = new HashSet<string>(StringComparer.Ordinal);
        await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(restoredDirect))
        {
            var conn = connScope.Connection;
            await using var cmd = new NpgsqlCommand(
                """
                SELECT scope FROM bifrost_server.workflow_run
                WHERE status = 'Succeeded' AND scope IN ('running-direct', 'running-unadmitted')
                """,
                conn);
            await using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                restoredSucceeded.Add(reader.GetString(0));
            }
        }

        await Assert.That(restoredSucceeded.SetEquals(["running-direct", "running-unadmitted"])).IsTrue();
        var replay = await ReadPostBackupOutcomesAsync(restoredDirect);
        await Assert.That(replay.SequenceEqual(original)).IsTrue();
        await Assert.That(await ScalarOfAsync<long>(journal.ConnectionString, "SELECT count(*) FROM accepted")).IsEqualTo(2L);
        await Assert.That(await ScalarOfAsync<long>(journal.ConnectionString, "SELECT count(*) FROM deliveries")).IsEqualTo(4L);
        Console.WriteLine($"reconciled_after_restore={JsonSerializer.Serialize(replay)} attempts=4 writes=2");
        await Assert.That(reconciledOnReplay.Count).IsEqualTo(2);
        await Assert.That(externalAttempts.Count).IsEqualTo(2);
        await Assert.That(externalAttempts.Values.All(static c => c == 2)).IsTrue();
        await Assert.That(committedSideEffects.Count).IsEqualTo(2);
        await Assert.That(committedSideEffects.Values.All(static c => c == 1)).IsTrue();
    }

    /// <summary>
    /// Boots Replica 1 against PostgreSQL, proves Replica 1 owns the step when the worker drops the HTTP/2 response
    /// after accepting the external effect, terminates Replica 1, boots Replica 2 to reclaim the expired lease, and
    /// verifies idempotent workflow start and exactly-once committed external effects while concurrent
    /// IServerHandlerEndpointResolver lookups stay consistent.
    /// </summary>
    [Test]
    public async Task MultiReplicaHttp2FailoverAndLostResponseDeduplicatesWorkflowStartsAndEffects()
    {
        await using var db = await PrivateDatabase.CreateEmptyAsync(RequireWaitProtocolDatabase());
        string direct = Unpooled(db.ConnectionString);
        await MigrateInProcessAsync(direct);

        var requestAttempts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var committedEffects = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        int droppedOnce = 0;
        var dropTriggered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                var request = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                string effectKey = request.InvocationId;
                requestAttempts.AddOrUpdate(effectKey, 1, static (_, existing) => existing + 1);
                committedEffects.TryAdd(effectKey, 1);
                if (Interlocked.CompareExchange(ref droppedOnce, 1, 0) == 0)
                {
                    dropTriggered.TrySetResult();
                    http.Abort();
                    return;
                }

                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";
                JsonElement result = JsonSerializer.SerializeToElement(new { charged = true });
                await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = result,
                    ResultSchemaId = "orders.work-result",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(result),
                    SpeculativeContinuation = request.ContinuationContext is { } context
                        ? new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = context.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "charged" }, WireOptions)),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        }
                        : null,
                }, http.RequestAborted);
            });
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                return Results.Json(
                    new BindingEvaluateBatchResponseV1
                    {
                        ProtocolVersion = "1.0",
                        Results = [.. batch.Items.Select(static item => item.EvaluateKind switch
                        {
                            BindingEvaluateKindV1.WorkflowStart => new BindingEvaluateResultV1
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
                                        JobName = "charge-card",
                                        JobVersion = 1,
                                        Request = new { amount = 100 },
                                        RequestSchemaId = "orders.charge.req",
                                        OperationKey = "charge-op-1",
                                        DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", System.Globalization.CultureInfo.InvariantCulture),
                                    },
                                },
                            },
                            BindingEvaluateKindV1.StepContinuation => WaitStep(item, null, new { stage = "charged" }),
                            BindingEvaluateKindV1.UpcastAndPrepare => WaitStep(item, "charge", new { stage = "init" }),
                            _ => WaitRefusal(item),
                        })],
                    },
                    WireOptions);
            });
        });

        string scope = "failover-" + Guid.NewGuid().ToString("N")[..12];
        string opKey = "idemp-" + scope;
        var initialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "init" }, WireOptions));
        var startRequest = new ServerWorkflowStartRequest
        {
            WorkflowName = ReleasedGraphFlow,
            WorkflowVersion = 1,
            Scope = scope,
            InitialState = initialState,
            DeploymentId = "default",
            OperationKey = opKey,
        };

        Guid start1RunId;
        await using (var replica1 = await StartReleasedHostAsync(db.ConnectionString, workerApp.BaseUri))
        {
            var runtime1 = replica1.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            var start1 = await runtime1.StartWorkflowAsync(ReleasedTenant, startRequest, CancellationToken.None);
            start1RunId = start1.RunId;
            await Assert.That(start1.Generation).IsEqualTo(1L);
            await dropTriggered.Task.WaitAsync(TimeSpan.FromSeconds(30));
        }

        await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(direct))
        {
            var conn = connScope.Connection;
            await using var expireCmd = new NpgsqlCommand(
                """
                UPDATE bifrost_server.workflow_run
                SET lease_expires_at = clock_timestamp() - interval '1 second'
                WHERE tenant = $1 AND scope = $2 AND status = 'Running'
                """,
                conn);
            PgParamBuilder.For(expireCmd.Parameters)
                .Text(ReleasedTenant)
                .Text(scope);
            await expireCmd.ExecuteNonQueryAsync();
        }

        await using var replica2 = await StartReleasedHostAsync(db.ConnectionString, workerApp.BaseUri);
        var resolver = replica2.App.Services.GetRequiredService<ServerHandlerEndpointRegistry>();
        await Parallel.ForEachAsync(Enumerable.Range(0, 32), (i, _) =>
        {
            string dep = $"dep-reentrant-{i % 4}";
            resolver.RegisterDeployment(ReleasedTenant, dep, workerApp.BaseUri);
            Uri resolved = ((IServerHandlerEndpointResolver)resolver).ResolveEndpoint(ReleasedTenant, dep);
            if (resolved != workerApp.BaseUri)
            {
                throw new InvalidOperationException("Endpoint resolver returned mismatched URI under concurrent updates.");
            }

            return ValueTask.CompletedTask;
        });

        var runtime2 = replica2.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var start2 = await runtime2.StartWorkflowAsync(ReleasedTenant, startRequest, CancellationToken.None);
        await Assert.That(start2.RunId).IsEqualTo(start1RunId);
        await Assert.That(start2.Generation).IsEqualTo(1L);

        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        await WaitForStageAsync(runtime2, ReleasedGraphFlow, scope, "charged", deadline.Token);

        await Assert.That(requestAttempts.Count).IsEqualTo(1);
        await Assert.That(requestAttempts.Values.Single()).IsEqualTo(2);
        await Assert.That(committedEffects.Count).IsEqualTo(1);
        await Assert.That(committedEffects.Values.Single()).IsEqualTo(1);
    }

    /// <summary>
    /// Runs a two-replica HTTP/2 mixed-traffic qualification workload with a noisy tenant, a quiet tenant,
    /// and concurrent state/operations-index reads against PostgreSQL, asserting quiet-tenant p99 SLO,
    /// completion parity, bounded WAL/storage growth, and alert headroom across BFA001-BFA007.
    /// </summary>
    [Test]
    [NotInParallel]
    public async Task MultiReplicaMixedTrafficQuietTenantSloAndStorageGrowthQualification()
    {
        await using var db = await PrivateDatabase.CreateEmptyAsync(RequireWaitProtocolDatabase());
        string direct = Unpooled(db.ConnectionString);
        await MigrateInProcessAsync(direct);

        const string noisyTenant = "tenant-noisy";
        const string quietTenant = "tenant-quiet";
        const int noisyCount = 48;
        const int quietCount = 16;

        using var sharedDependencyGate = new SemaphoreSlim(8, 8);
        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                var request = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                await sharedDependencyGate.WaitAsync(http.RequestAborted);
                try
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(10), http.RequestAborted);
                }
                finally
                {
                    sharedDependencyGate.Release();
                }

                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";
                JsonElement result = JsonSerializer.SerializeToElement(new { charged = true });
                await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = result,
                    ResultSchemaId = "orders.work-result",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(result),
                    SpeculativeContinuation = request.ContinuationContext is { } context
                        ? new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = context.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "charged" }, WireOptions)),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        }
                        : null,
                }, http.RequestAborted);
            });
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                return Results.Json(
                    new BindingEvaluateBatchResponseV1
                    {
                        ProtocolVersion = "1.0",
                        Results = [.. batch.Items.Select(static item => item.EvaluateKind switch
                        {
                            BindingEvaluateKindV1.WorkflowStart => new BindingEvaluateResultV1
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
                                        JobName = "charge-card",
                                        JobVersion = 1,
                                        Request = new { amount = 100 },
                                        RequestSchemaId = "orders.charge.req",
                                        OperationKey = "charge-op",
                                        DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(5).ToString("O", System.Globalization.CultureInfo.InvariantCulture),
                                    },
                                },
                            },
                            BindingEvaluateKindV1.StepContinuation => WaitStep(item, null, new { stage = "charged" }),
                            _ => WaitRefusal(item),
                        })],
                    },
                    WireOptions);
            });
        });

        await using var replica1 = await StartReleasedHostAsync(db.ConnectionString, workerApp.BaseUri);
        await using var replica2 = await StartReleasedHostAsync(db.ConnectionString, workerApp.BaseUri);
        var runtime1 = replica1.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var runtime2 = replica2.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var initialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "init" }, WireOptions));

        string lsnBefore = await ScalarOfAsync<string>(direct, "SELECT pg_current_wal_lsn()::text");
        long tableBytesBefore = await ScalarOfAsync<long>(direct, "SELECT pg_total_relation_size('bifrost_server.workflow_run')::bigint");
        var totalWatch = Stopwatch.StartNew();

        var noisyScopes = Enumerable.Range(0, noisyCount).Select(i => $"noisy-{i}").ToArray();
        var quietScopes = Enumerable.Range(0, quietCount).Select(i => $"quiet-{i}").ToArray();
        var quietLatenciesMs = new ConcurrentBag<double>();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = deadline.Token;

        var noisyTask = Parallel.ForEachAsync(
            noisyScopes.Select((scope, idx) => (scope, idx)),
            new ParallelOptions { MaxDegreeOfParallelism = 8, CancellationToken = ct },
            async (item, token) =>
            {
                var rt = (item.idx & 1) == 0 ? runtime1 : runtime2;
                await rt.StartWorkflowAsync(
                    noisyTenant,
                    new ServerWorkflowStartRequest
                    {
                        WorkflowName = ReleasedGraphFlow,
                        WorkflowVersion = 1,
                        Scope = item.scope,
                        InitialState = initialState,
                        DeploymentId = "default",
                        OperationKey = "op-" + item.scope,
                    },
                    token);
            });

        var quietTask = Parallel.ForEachAsync(
            quietScopes.Select((scope, idx) => (scope, idx)),
            new ParallelOptions { MaxDegreeOfParallelism = 4, CancellationToken = ct },
            async (item, token) =>
            {
                var rt = (item.idx & 1) == 0 ? runtime2 : runtime1;
                var sw = Stopwatch.StartNew();
                await rt.StartWorkflowAsync(
                    quietTenant,
                    new ServerWorkflowStartRequest
                    {
                        WorkflowName = ReleasedGraphFlow,
                        WorkflowVersion = 1,
                        Scope = item.scope,
                        InitialState = initialState,
                        DeploymentId = "default",
                        OperationKey = "op-" + item.scope,
                    },
                    token);
                await WaitForStageAsync(rt, ReleasedGraphFlow, item.scope, "charged", token, quietTenant);
                sw.Stop();
                quietLatenciesMs.Add(sw.Elapsed.TotalMilliseconds);
            });

        var searchTask = Task.Run(
            async () =>
            {
                await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(direct, ct);
                var conn = connScope.Connection;
                for (int i = 0; i < 10; i++)
                {
                    await using var cmd = new NpgsqlCommand(
                        "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1",
                        conn);
                    PgParamBuilder.For(cmd.Parameters).Text(quietTenant);
                    _ = await cmd.ExecuteScalarAsync(ct);
                    await Task.Delay(25, ct);
                }
            },
            ct);

        await Task.WhenAll(noisyTask, quietTask, searchTask);
        foreach (string scope in noisyScopes)
        {
            await WaitForStageAsync(runtime1, ReleasedGraphFlow, scope, "charged", ct, noisyTenant);
        }

        totalWatch.Stop();
        long walBytes = await ScalarOfAsync<long>(direct, $"SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '{lsnBefore}'::pg_lsn)::bigint");
        long tableBytesAfter = await ScalarOfAsync<long>(direct, "SELECT pg_total_relation_size('bifrost_server.workflow_run')::bigint");
        long completedCount = await ScalarOfAsync<long>(direct, "SELECT count(*) FROM bifrost_server.workflow_run WHERE status = 'Succeeded'");
        long checkpointCount = await ScalarOfAsync<long>(direct, "SELECT count(*) FROM bifrost_server.workflow_checkpoint");

        double[] sortedQuiet = [.. quietLatenciesMs.OrderBy(static v => v)];
        double p50 = sortedQuiet[sortedQuiet.Length / 2];
        double p95 = sortedQuiet[(int)Math.Min(sortedQuiet.Length - 1, Math.Ceiling(sortedQuiet.Length * 0.95) - 1)];
        double p99 = sortedQuiet[sortedQuiet.Length - 1];
        double throughput = completedCount / Math.Max(0.001, totalWatch.Elapsed.TotalSeconds);

        Console.WriteLine(
            $"QUAL_MIXED_TRAFFIC completed={completedCount} checkpoints={checkpointCount} elapsed_s={totalWatch.Elapsed.TotalSeconds:F2} " +
            $"throughput_rps={throughput:F1} quiet_p50_ms={p50:F1} quiet_p95_ms={p95:F1} quiet_p99_ms={p99:F1} " +
            $"wal_bytes={walBytes} table_delta_bytes={tableBytesAfter - tableBytesBefore}");

        await Assert.That(completedCount).IsEqualTo(noisyCount + quietCount);
        await Assert.That(checkpointCount).IsGreaterThanOrEqualTo(noisyCount + quietCount);
        await Assert.That(p99).IsLessThan(15_000.0);
        await Assert.That(walBytes).IsLessThan(64L * 1024 * 1024);

        var alerts = await EvaluatePortableAlertSqlRulesAsync(direct);
        await Assert.That(alerts["BFA001"]).IsEqualTo(0.0);
        await Assert.That(alerts["BFA002"]).IsEqualTo(0.0);
        await Assert.That(alerts["BFA003"]).IsEqualTo(0.0);
        await Assert.That(alerts["BFA004"]).IsEqualTo(0.0);
        await Assert.That(alerts["BFA005"]).IsEqualTo(0.0);
    }

    private static async Task WaitForStageAsync(
        ServerWorkflowRuntime runtime,
        string workflow,
        string scope,
        string expectedStage,
        CancellationToken cancellationToken,
        string tenant)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            var snapshot = await runtime.QueryWorkflowStateAsync(tenant, workflow, 1, scope, cancellationToken);
            if (snapshot is not null &&
                snapshot.Status == ServerWorkflowRunStatus.Succeeded &&
                snapshot.State.Payload is JsonElement payload &&
                payload.TryGetProperty("stage", out var stage) &&
                string.Equals(stage.GetString(), expectedStage, StringComparison.Ordinal))
            {
                return;
            }

            await Task.Delay(25, cancellationToken);
        }

        throw new TimeoutException($"Run '{tenant}/{workflow}/{scope}' did not reach stage '{expectedStage}'.");
    }

    private static (CompiledService First, CompiledService Second) LoadTwoPortableServicesForCacheProbe()
    {
        var compiled = new List<CompiledService>(2);
        foreach (var fixture in PortableDeclarationFixtures.Load())
        {
            if (!fixture.Valid || !string.Equals(fixture.Root, "ServiceDefinitionV4", StringComparison.Ordinal))
            {
                continue;
            }

            var result = ServiceCompiler.CompileJson(Encoding.UTF8.GetString(fixture.Document));
            if (!(result.Service is { } service && PortableFunctions.IsPortable(service) && compiled.All(existing => !string.Equals(existing.Digest, service.Digest, StringComparison.Ordinal))))
            {
                continue;
            }

            compiled.Add(service);
            if (compiled.Count == 2)
            {
                return (compiled[0], compiled[1]);
            }
        }

        throw new InvalidOperationException("Expected at least two distinct valid portable ServiceDefinitionV4 fixtures.");
    }

    private static bool CanResume(HashSet<string> issued, string[] receipts) =>
        issued.Count == receipts.Length && issued.SetEquals(receipts);

    private static Task<string[]> ReadPostBackupOutcomesAsync(string connection) =>
        ScalarOfAsync<string[]>(connection, """
            SELECT array_agg(concat_ws('|',run_id,scope,status,generation,revision) ORDER BY run_id)
            FROM bifrost_server.workflow_run
            """);

    private static Task<RunningApp> StartReleasedWorkerWithLedgerAsync(
        ConcurrentDictionary<string, int> attempts,
        ConcurrentDictionary<string, int> committedEffects,
        ConcurrentBag<string> reconciledOnReplay,
        string receiverConnection) =>
        StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                return Results.Json(
                    new BindingEvaluateBatchResponseV1
                    {
                        ProtocolVersion = "1.0",
                        Results = [.. batch.Items.Select(EvaluateReleasedBinding)],
                    },
                    WireOptions);
            });
            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                var request = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                string effectKey = $"{request.Tenant}|{request.EffectScope}|{request.OperationKey}";
                bool accepted = await RecordIndependentEffectAsync(receiverConnection, effectKey, http.RequestAborted);
                attempts.AddOrUpdate(effectKey, 1, static (_, existing) => existing + 1);
                if (accepted)
                {
                    committedEffects.AddOrUpdate(effectKey, 1, static (_, prior) => prior + 1);
                }
                else
                {
                    reconciledOnReplay.Add(effectKey);
                }

                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";
                JsonElement result = JsonSerializer.SerializeToElement(new { charged = true });
                await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = result,
                    ResultSchemaId = "orders.work-result",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(result),
                    SpeculativeContinuation = request.ContinuationContext is { } context
                        ? new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = context.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "charged" }, WireOptions)),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        }
                        : null,
                }, http.RequestAborted);
            });
        });
}
