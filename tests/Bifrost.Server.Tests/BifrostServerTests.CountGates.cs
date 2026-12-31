// =============================================================================
// <copyright file="BifrostServerTests.CountGates.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// The count gates of DR-15 for the server host (task 3.12). Each case runs the real server runtime on a database whose
/// data source is the shared <see cref="ExchangeCounter"/>, so each exchange that the host sends is counted. The number in an
/// assertion is the number of the design: a measurement that is worse is a failing case, and the literal stays. The cases of
/// the WAL, HOT and scan jobs are in the existing batch case that already measures them on the server.
/// </summary>
public sealed partial class BifrostServerTests
{
    private const string TwoGateFlow = "server-two-gate-flow";
    private const string TwoGateDeployment = "dep-count-two-gates";

    private static readonly string[] ServerLaneFunctions =
    [
        "advance_leases_v2(",
        "hand_off_lease_v2(",
        "hand_off_lease_compact_v1(",
        "hand_off_v2(",
        "finish_carriers_v2(",
        "claim_queued_leases_v2(",
        "hand_off_cross_pool_v1(",
    ];

    private static readonly System.Text.RegularExpressions.Regex ServerWaitCall =
        new(@"bifrost_server\.(read_workflow_snapshots|register_waits_batch|deliver_signals_batch|deliver_signals_and_claim_batch|record_approvals_and_claim_batch|apply_wait_inputs)_v1\(", System.Text.RegularExpressions.RegexOptions.Compiled);

    private static readonly System.Text.RegularExpressions.Regex ServerNewProtocolCall = new(
        @"bifrost_server\.(read_workflow_snapshots|register_waits_batch|start_children_batch|deliver_signals_batch|deliver_signals_and_claim_batch|record_approvals_and_claim_batch|finish_parallel_arms_and_fold_joins_batch|apply_wait_inputs|renew_leases|hand_off_cross_pool|migrate_run|abandon_run|claim_emission_relays|settle_emission_relays|publish_program|activate_program|claim_workflow_names|retire_program|publish_adapter|read_program_catalog)_v1\(",
        System.Text.RegularExpressions.RegexOptions.Compiled);

    /// <summary>
    /// A count job with no case fails by its name. The control gives the check a job that nobody measures, and the check
    /// must name it.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task EveryCountJobOfTheServerHostHasACaseOrAProvenDeferral()
    {
        var assembly = typeof(BifrostServerTests).Assembly;
        await Assert.That(CountGates.Missing(CountGates.Catalog, assembly, CountHost.Server)).IsEmpty();
        CountJob[] withAJobNobodyMeasures = [.. CountGates.Catalog, new CountJob("job-with-no-case", [CountHost.Server], "none")];
        await Assert.That(string.Join(',', CountGates.Missing(withAJobNobodyMeasures, assembly, CountHost.Server))).IsEqualTo("job-with-no-case");
    }

    /// <summary>
    /// A deferral is true only while the source of the server has no code for the capability. Each deferred job names a
    /// marker, a name that the capability brings, and the case fails when the marker appears in the source, so the case that
    /// the deferral stands for cannot be forgotten. The control is the marker of a capability that the server has.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task EachDeferredCountJobStandsForACapabilityThatTheServerDoesNotHaveYet()
    {
        string source = Path.Combine(RepositoryRoot(), "src", "Bifrost.Server");
        string[] files = [.. Directory.EnumerateFiles(source, "*.cs", SearchOption.AllDirectories).Where(static path => !path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal))];
        string text = string.Concat(await Task.WhenAll(files.Select(static file => File.ReadAllTextAsync(file))));
        await Assert.That(text.Contains("RegisterWaitAsync", StringComparison.Ordinal)).IsTrue();

        foreach (var job in CountGates.Catalog.Where(static job => job.Deferred?.ContainsKey(CountHost.Server) == true))
        {
            var deferral = job.Deferred![CountHost.Server];
            await Assert.That(text.Contains(deferral.Marker, StringComparison.Ordinal)).IsFalse()
                .Because($"{job.Id}: the server now has {deferral.Marker}, so task {deferral.Task} has landed and the job needs its case");
        }
    }

    /// <summary>
    /// Each position of the one declaration in <c>Bifrost.Durable</c> has a restart case on the server host, or a deferral
    /// whose marker the server source does not contain yet (task 3.14). The control gives the check a position that nobody
    /// restarts, and the check must name it.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task EveryDurablePositionHasARestartCaseOnTheServerHost()
    {
        var assembly = typeof(BifrostServerTests).Assembly;
        await Assert.That(RecoveryCases.Missing(RecoveryCases.Catalog(), assembly, CountHost.Server)).IsEmpty();
        await Assert.That(RecoveryCases.Unknown(assembly)).IsEmpty();
        string[] withAGap = [.. RecoveryCases.Catalog(), "PositionWithNoCase"];
        await Assert.That(string.Join(',', RecoveryCases.Missing(withAGap, assembly, CountHost.Server))).IsEqualTo("PositionWithNoCase");

        string source = Path.Combine(RepositoryRoot(), "src", "Bifrost.Server");
        string[] files = [.. Directory.EnumerateFiles(source, "*.cs", SearchOption.AllDirectories).Where(static path => !path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal))];
        string text = string.Concat(await Task.WhenAll(files.Select(static file => File.ReadAllTextAsync(file))));
        await Assert.That(text.Contains("RegisterWaitAsync", StringComparison.Ordinal)).IsTrue();
        foreach (var ((position, host), deferral) in RecoveryCases.Deferred.Where(static pair => pair.Key.Host == CountHost.Server))
        {
            await Assert.That(text.Contains(deferral.Marker, StringComparison.Ordinal)).IsFalse()
                .Because($"{position} on {host}: the server now has {deferral.Marker}, so task {deferral.Task} has landed and the position needs its restart case");
        }
    }

    /// <summary>
    /// A same-pool run of three steps takes four lane calls: the start, two hand-offs and the finish. It reads no snapshot
    /// and writes no allocator row.
    /// Attach can read the terminal commit before Npgsql logs its completion. Wait for all three dispatched steps
    /// before taking either counter sample so the last exchange is charged to the run that sent it.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("three-step-same-pool", CountHost.Server)]
    public async Task AServerRunOfThreeStepsTakesFourLaneCallsAndReadsNoSnapshot()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints => MapHotThreeStepWorker(endpoints, TimeSpan.Zero));
        var counter = new ExchangeCounter();
        await using var server = await StartLoggedServerHostAsync(
            db.ConnectionString, workerApp.BaseUri, counter, 64, backgroundRecovery: false);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        var dispatcher = server.App.Services.GetRequiredKeyedService<PostgresWorkDispatcher>("default");
        await runtime.InitializeAsync();
        runtime.RegisterWorkflowRoute("dep-hot-wf", ServerWorkflowRuntime.EmptyGraphDigest, "hot-three-step", 1);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        async Task RunAsync(string scope)
        {
            long target = dispatcher.CompletedCount + 3;
            await runtime.StartWorkflowAsync("tenant-count", new ServerWorkflowStartRequest
            {
                WorkflowName = "hot-three-step",
                WorkflowVersion = 1,
                Scope = scope,
                DeploymentId = "dep-hot-wf",
                InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { step = 0 }, WireOptions)),
            });
            var settled = await runtime.AttachWorkflowAsync("tenant-count", "hot-three-step", 1, scope, deadline.Token);
            await Assert.That(settled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            _ = await ServerWorkflowRuntime.WaitForDispatcherCompletedCountAsync(dispatcher, target, deadline.Token);
        }

        await RunAsync("warm");
        long before = ServerLaneCalls(counter);
        long snapshots = counter.Count("read_workflow_snapshots_v1(");
        long mark = counter.Exchanges;
        await RunAsync("measured");

        await Assert.That(ServerLaneCalls(counter) - before).IsEqualTo(4L).Because(string.Join('\n', counter.Log.Skip((int)mark).Select(static line => line.Length <= 110 ? line : line[..110])));
        await Assert.That(counter.Count("read_workflow_snapshots_v1(") - snapshots).IsEqualTo(0L);
        await Assert.That(await CountRowsAsync(db.ConnectionString, "SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1", "tenant-count")).IsEqualTo(0L);
    }

    /// <summary>
    /// A run enters a named wait in one kernel call, the wait registration. The start of a run into a signal wait is the entry
    /// that the server has today. The case counts the kernel calls of the start, with the warm-up run before it.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("wait-entry", CountHost.Server)]
    public async Task AServerRunEntersANamedWaitInOneExchange()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartWaitWorkerAsync(item => item.EvaluateKind switch
        {
            BindingEvaluateKindV1.WorkflowStart => WaitStep(item, "await-payment", new { stage = "asked" }),
            _ => WaitRefusal(item),
        });
        var counter = new ExchangeCounter();
        await using var server = await StartLoggedServerHostAsync(db.ConnectionString, workerApp.BaseUri, counter);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson(SignalDeployment, CompileServerSignalCatalog().PortableJson);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await runtime.StartWorkflowAsync("tenant-count", StartOf(SignalFlow, "warm", SignalDeployment), deadline.Token);

        long mark = counter.Exchanges;
        long calls = ServerWaitCalls(counter);
        var started = await runtime.StartWorkflowAsync("tenant-count", StartOf(SignalFlow, "measured", SignalDeployment), deadline.Token);

        await Assert.That(started.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(ServerWaitCalls(counter) - calls).IsEqualTo(1L).Because($"{counter.Exchanges - mark} exchanges in all: " + ServerLog(counter, mark));
    }

    /// <summary>A signal and an approval for a run that waits take two kernel calls each: the first answers with the snapshot and the second applies. The kernel calls are the exchanges of the protocol. The host sends more statements around them, such as the read of the run for the reply, and the message of the case lists them.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("approval-or-signal", CountHost.Server)]
    public async Task AServerSignalAndAServerApprovalForAWaitingRunTakeTwoExchangesEach()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartWaitWorkerAsync(item => item.EvaluateKind switch
        {
            BindingEvaluateKindV1.WorkflowStart when item.WorkflowName == "server-approval-flow" => WaitStep(item, "manager-approval", new { stage = "asked" }),
            BindingEvaluateKindV1.WorkflowStart => WaitStep(item, "await-payment", new { stage = "asked" }),
            BindingEvaluateKindV1.SignalDelivered => WaitStep(item, null, new { stage = "paid" }),
            BindingEvaluateKindV1.ApprovalDecided => WaitStep(item, null, new { stage = "decided" }),
            _ => WaitRefusal(item),
        });
        var counter = new ExchangeCounter();
        await using var server = await StartLoggedServerHostAsync(db.ConnectionString, workerApp.BaseUri, counter);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson(SignalDeployment, CompileServerSignalCatalog().PortableJson);
        runtime.RegisterPortableServiceJson("dep-count-approvals", CompileServerApprovalCatalog().PortableJson);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var grants = new HashSet<string>(StringComparer.Ordinal) { "orders.approve" };

        for (int round = 0; round < 2; round++)
        {
            await runtime.StartWorkflowAsync("tenant-count", StartOf(SignalFlow, "signal-" + round, SignalDeployment), deadline.Token);
            long mark = counter.Exchanges;
            long calls = ServerWaitCalls(counter);
            var paid = await runtime.SignalWorkflowAsync("tenant-count", SignalFlow, 1, "signal-" + round, SignalOf(PaymentSignal, "pay-" + round), deadline.Token);
            await Assert.That(paid.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
            await Assert.That(ServerWaitCalls(counter) - calls).IsEqualTo(2L).Because("signal, round " + round + ": " + ServerLog(counter, mark));

            await runtime.StartWorkflowAsync("tenant-count", StartOf("server-approval-flow", "approval-" + round, "dep-count-approvals"), deadline.Token);
            var visit = await ReadApprovalVisitAsync(db.ConnectionString, "tenant-count", "approval-" + round);
            mark = counter.Exchanges;
            calls = ServerWaitCalls(counter);
            var decided = await runtime.DecideServerApprovalAsync(visit.ApprovalId, Guid.CreateVersion7(), "manager-1", true, grants, deadline.Token);
            await Assert.That(decided).IsNotNull();
            await Assert.That(ServerWaitCalls(counter) - calls).IsEqualTo(2L).Because("approval, round " + round + ": " + ServerLog(counter, mark));
        }
    }

    /// <summary>
    /// A signal that comes while the step of a run is still running is buffered in one exchange, and each further one takes one
    /// more. The case holds the step of the worker open, sends three signals, and then releases it.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("buffered-signal-chain", CountHost.Server)]
    public async Task AnEarlyServerSignalAndEachFurtherBufferedSignalTakeOneExchange()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var workerApp = await StartLoopbackHttp2AppAsync(endpoints => MapHotThreeStepWorker(endpoints, TimeSpan.Zero, async (_, _) =>
        {
            entered.TrySetResult();
            await release.Task.WaitAsync(TimeSpan.FromSeconds(30));
            return false;
        }));
        var counter = new ExchangeCounter();
        await using var server = await StartLoggedServerHostAsync(db.ConnectionString, workerApp.BaseUri, counter, 64);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterWorkflowRoute("dep-hot-wf", ServerWorkflowRuntime.EmptyGraphDigest, "hot-three-step", 1);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await runtime.StartWorkflowAsync("tenant-count", new ServerWorkflowStartRequest
        {
            WorkflowName = "hot-three-step",
            WorkflowVersion = 1,
            Scope = "early",
            DeploymentId = "dep-hot-wf",
            InitialState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { step = 0 }, WireOptions)),
        });
        await entered.Task.WaitAsync(deadline.Token);

        try
        {
            for (int index = 0; index < 3; index++)
            {
                long mark = counter.Exchanges;
                long calls = ServerWaitCalls(counter);
                _ = await runtime.SignalWorkflowAsync("tenant-count", "hot-three-step", 1, "early", SignalOf("go", "early-" + index), deadline.Token);

                await Assert.That(ServerWaitCalls(counter) - calls).IsEqualTo(1L).Because("signal " + index + ": " + ServerLog(counter, mark));
            }
        }
        finally
        {
            release.TrySetResult();
        }
    }

    /// <summary>
    /// A signal that loses one race takes three exchanges: the first apply that answers with the snapshot, the apply that
    /// answers <c>Stale</c> because another signal won while the worker decided, and the apply that wins. The winner is sent
    /// from inside the decision of the worker, and its own exchanges are muted.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("lost-race", CountHost.Server)]
    public async Task AServerSignalThatLosesOneRaceTakesThreeExchanges()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        var counter = new ExchangeCounter();
        ServerWorkflowRuntime? runtime = null;
        int raced = 0;
        await using var workerApp = await StartWaitWorkerAsync(async (item, ct) =>
        {
            if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
            {
                return WaitStep(item, "gate-one", new { stage = "asked" });
            }

            int amount = JsonSerializer.SerializeToElement(item.Arguments[0], WireOptions).GetProperty("payload").GetProperty("amount").GetInt32();
            if (item.CurrentNode == "gate-one" && amount == 2 && Interlocked.Exchange(ref raced, 1) == 0)
            {
                using var quiet = counter.Mute();
                _ = await runtime!.SignalWorkflowAsync("tenant-count", TwoGateFlow, 1, "raced", SignalOf(PaymentSignal, "winner", 1), ct);
            }

            return item.CurrentNode == "gate-one" ? WaitStep(item, "gate-two", new { stage = "one" }) : WaitStep(item, null, new { stage = "done" });
        });
        await using var server = await StartLoggedServerHostAsync(db.ConnectionString, workerApp.BaseUri, counter);
        runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson(TwoGateDeployment, CompileServerTwoGateCatalog().PortableJson);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await runtime.StartWorkflowAsync("tenant-count", StartOf(TwoGateFlow, "raced", TwoGateDeployment), deadline.Token);

        long mark = counter.Exchanges;
        long calls = ServerWaitCalls(counter);
        var delivered = await runtime.SignalWorkflowAsync("tenant-count", TwoGateFlow, 1, "raced", SignalOf(PaymentSignal, "loser", 2), deadline.Token);

        await Assert.That(Volatile.Read(ref raced)).IsEqualTo(1);
        await Assert.That(delivered.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded);
        await Assert.That(ServerWaitCalls(counter) - calls).IsEqualTo(3L).Because(ServerLog(counter, mark));
    }

    /// <summary>
    /// No run of the server writes an allocator intent row: not a run that waits for a signal, not a run that waits for an
    /// approval, not a run whose worker fails the decision, and not the three-step run. The count is the inserts into the
    /// table, which a finished run does not undo.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [NotInParallel]
    [CountGate("allocator-rows", CountHost.Server)]
    public async Task ServerRunsWriteNoAllocatorRowAfterASignalAnApprovalOrAFailure()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartWaitWorkerAsync(item => (item.EvaluateKind, item.WorkflowName) switch
        {
            (BindingEvaluateKindV1.WorkflowStart, "server-approval-flow") => WaitStep(item, "manager-approval", new { stage = "asked" }),
            (BindingEvaluateKindV1.WorkflowStart, SignalFlow) => WaitStep(item, "await-payment", new { stage = "asked" }),
            (BindingEvaluateKindV1.SignalDelivered, _) => WaitStep(item, null, new { stage = "paid" }),
            (BindingEvaluateKindV1.ApprovalDecided, _) => WaitStep(item, null, new { stage = "decided" }),
            _ => WaitRefusal(item),
        });
        var counter = new ExchangeCounter();
        await using var server = await StartLoggedServerHostAsync(db.ConnectionString, workerApp.BaseUri, counter);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson(SignalDeployment, CompileServerSignalCatalog().PortableJson);
        runtime.RegisterPortableServiceJson("dep-count-approvals", CompileServerApprovalCatalog().PortableJson);
        runtime.RegisterWorkflowRoute("default", new string('9', 64), "refused-wf", 1);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        long before = await IntentInsertsAsync(db.ConnectionString);

        await runtime.StartWorkflowAsync("tenant-count", StartOf(SignalFlow, "signal", SignalDeployment), deadline.Token);
        _ = await runtime.SignalWorkflowAsync("tenant-count", SignalFlow, 1, "signal", SignalOf(PaymentSignal, "pay-1"), deadline.Token);
        await runtime.StartWorkflowAsync("tenant-count", StartOf("server-approval-flow", "approval", "dep-count-approvals"), deadline.Token);
        var visit = await ReadApprovalVisitAsync(db.ConnectionString, "tenant-count", "approval");
        _ = await runtime.DecideServerApprovalAsync(visit.ApprovalId, Guid.CreateVersion7(), "manager-1", true, new HashSet<string>(StringComparer.Ordinal) { "orders.approve" }, deadline.Token);
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(
            () => runtime.StartWorkflowAsync("tenant-count", StartOf("refused-wf", "failure"), deadline.Token).AsTask());
        await Assert.That(refused?.Message).Contains("Workflow start binding evaluation failed");

        long after = await IntentInsertsAsync(db.ConnectionString);
        for (long previous = -1; after != previous;)
        {
            previous = after;
            await Task.Delay(300, deadline.Token);
            after = await IntentInsertsAsync(db.ConnectionString);
        }

        await Assert.That(after - before).IsEqualTo(0L).Because(ServerLog(counter, 0));
    }

    /// <summary>
    /// A host with nothing to do sends none of the statements that this stack adds. The statements of v4.1.0 are counted in
    /// the message. The window is one second after the host has settled: an absence has no event to wait for.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("idle-statements", CountHost.Server)]
    public async Task AnIdleServerHostSendsNoStatementOfTheNewProtocol()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var workerApp = await StartWaitWorkerAsync(item => item.EvaluateKind switch
        {
            BindingEvaluateKindV1.WorkflowStart => WaitStep(item, "await-payment", new { stage = "asked" }),
            BindingEvaluateKindV1.SignalDelivered => WaitStep(item, null, new { stage = "paid" }),
            _ => WaitRefusal(item),
        });
        var counter = new ExchangeCounter();
        await using var server = await StartLoggedServerHostAsync(db.ConnectionString, workerApp.BaseUri, counter);
        var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        await runtime.InitializeAsync();
        runtime.RegisterPortableServiceJson(SignalDeployment, CompileServerSignalCatalog().PortableJson);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await runtime.StartWorkflowAsync("tenant-count", StartOf(SignalFlow, "idle", SignalDeployment), deadline.Token);
        _ = await runtime.SignalWorkflowAsync("tenant-count", SignalFlow, 1, "idle", SignalOf(PaymentSignal, "pay-1"), deadline.Token);
        await Task.Delay(TimeSpan.FromMilliseconds(1500), deadline.Token);
        long before = counter.Exchanges;
        long added = counter.CountMatching(ServerNewProtocolCall);
        await Task.Delay(TimeSpan.FromMilliseconds(1000), deadline.Token);

        await Assert.That(counter.CountMatching(ServerNewProtocolCall) - added).IsEqualTo(0L)
            .Because($"{counter.Exchanges - before} statements in the idle second, of the kinds of v4.1.0");
    }

    /// <summary>
    /// A start reads the same number of shared buffers with 10,000 run-ready and overdue timer rows in its pool as with none.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("admission-buffers", CountHost.Server)]
    public async Task TenThousandDueRowsAddNoBufferToAServerStart()
    {
        await using var db = await PrivateDatabase.CreateAsync(RequireWaitProtocolDatabase());
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await ServerWorkflowRuntime.InitializeStorageAsync(source, CancellationToken.None, "default", 1024, 1024);
        string pool = "adm-" + Guid.NewGuid().ToString("N")[..8];
        await CountGates.StartBuffersAsync(source, pool, "warm");
        long empty = await CountGates.StartBuffersAsync(source, pool, "empty");
        await CountGates.AddDueRowsAsync(source, pool, 10_000);
        long loaded = await CountGates.StartBuffersAsync(source, pool, "loaded");

        await Assert.That(loaded - empty).IsEqualTo(0L).Because($"buffers with no rows {empty}, with 10,000 rows {loaded}");
    }

    private static Task<long> IntentInsertsAsync(string connectionString) =>
        CountRowsAsync(
            connectionString,
            "SELECT COALESCE((SELECT n_tup_ins FROM pg_stat_user_tables WHERE schemaname = 'bifrost_allocation' AND relname = 'intent'), 0)::bigint + length($1)::bigint",
            string.Empty);

    private static long ServerWaitCalls(ExchangeCounter counter) => counter.CountMatching(ServerWaitCall);

    private static long ServerLaneCalls(ExchangeCounter counter) => ServerLaneFunctions.Sum(counter.Count);

    private static string ServerLog(ExchangeCounter counter, long since) =>
        string.Join('\n', counter.Log.Skip((int)since).Select(static line => line.Length <= 110 ? line : line[..110]));

    private static string RepositoryRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
        {
            directory = directory.Parent;
        }

        return directory?.FullName ?? throw new InvalidOperationException("The repository root, which holds bifrost.slnx, was not found above the test binaries.");
    }

    private static CompiledService CompileServerTwoGateCatalog()
    {
        var compilation = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "server-two-gate-service",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey(TwoGateFlow, 1),
                    "orders.state",
                    "gate-one",
                    [
                        new NodeDefinition(
                            "gate-one",
                            NodeKind.Signal,
                            [
                                new EdgeDefinition(
                                    EdgeKind.Signaled,
                                    "signaled",
                                    "gate-two",
                                    new BindingReference("orders.on-first", ["orders.state", "orders.payment"], "orders.state")),
                                new EdgeDefinition(EdgeKind.TimedOut, "timed-out", "expired"),
                            ],
                            Timeout: TimeSpan.FromMinutes(5))
                        {
                            Signal = new SignalDefinition(PaymentSignal, "orders.payment"),
                        },
                        new NodeDefinition(
                            "gate-two",
                            NodeKind.Signal,
                            [
                                new EdgeDefinition(
                                    EdgeKind.Signaled,
                                    "signaled",
                                    "paid",
                                    new BindingReference("orders.on-second", ["orders.state", "orders.payment"], "orders.state")),
                                new EdgeDefinition(EdgeKind.TimedOut, "timed-out", "expired"),
                            ],
                            Timeout: TimeSpan.FromMinutes(5))
                        {
                            Signal = new SignalDefinition(PaymentSignal, "orders.payment"),
                        },
                        new NodeDefinition("paid", NodeKind.End, []),
                        new NodeDefinition("expired", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        });
        return compilation.IsSuccess && compilation.Service is { } service
            ? service
            : throw new InvalidOperationException("Failed to compile the two-gate catalog: " + string.Join("; ", compilation.Diagnostics.Select(static d => d.Code + " " + d.Message)));
    }
}
