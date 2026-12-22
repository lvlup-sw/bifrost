// =============================================================================
// <copyright file="WorkflowCoordinatorTests.CountGates.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Reflection;
using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Bifrost.Durable.Allocation;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using WorkflowKernel = Bifrost.Durable.Workflow.Kernel.WorkflowKernel;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The count gates of DR-15 for the embedded host (task 3.12). Each case runs real workflows through one embedded kernel
/// host whose data source is the shared <see cref="ExchangeCounter"/>, so each exchange that the host sends is counted
/// and the number in the assertion is the number of the design. A measurement that is worse than the design is
/// a failing case, and the literal stays.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    private const string CountService = "count-gates";

    private static readonly System.Text.RegularExpressions.Regex NewProtocolCall = new(
        @"bifrost_server\.(read_workflow_snapshots|register_wait|start_children|apply_wait_inputs|renew_leases|hand_off_cross_pool|migrate_run|abandon_run|claim_emission_relays|settle_emission_relays|publish_program|activate_program|claim_workflow_names|retire_program|publish_adapter|read_program_catalog)_v1\(",
        System.Text.RegularExpressions.RegexOptions.Compiled);

    private static readonly string[] FinishFunctions =
    [
        "hand_off_lease_v2(",
        "hand_off_v2(",
        "advance_leases_v2(",
        "finish_carriers_v2(",
        "hand_off_cross_pool_v1(",
    ];

    /// <summary>
    /// A count job with no case fails by its name. The control gives the check a job that nobody measures, and the
    /// check must name it.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task EveryCountJobOfTheEmbeddedHostHasACase()
    {
        await Assert.That(CountGates.Missing(CountGates.Catalog, typeof(WorkflowCoordinatorTests).Assembly, CountHost.Embedded)).IsEmpty();
        CountJob[] withAJobNobodyMeasures = [.. CountGates.Catalog, new CountJob("job-with-no-case", [CountHost.Embedded], "none")];
        await Assert.That(string.Join(',', CountGates.Missing(withAJobNobodyMeasures, typeof(WorkflowCoordinatorTests).Assembly, CountHost.Embedded)))
            .IsEqualTo("job-with-no-case");
    }

    /// <summary>
    /// A same-pool run of three steps takes four lane calls: the claim of the first step, two hand-offs and the finish.
    /// It reads no snapshot and writes no allocator row. The control is the counter itself: a run of one step takes two
    /// lane calls.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("three-step-same-pool", CountHost.Embedded)]
    public async Task ASameRunOfThreeStepsTakesFourLaneCallsAndReadsNoSnapshot()
    {
        await using var bench = await CountBench.StartAsync();
        await bench.RunToEndAsync("three");

        long before = bench.LaneCalls;
        long snapshots = bench.Exchanges.Count("read_workflow_snapshots_v1");
        long mark = bench.Exchanges.Exchanges;
        await bench.RunDirectToEndAsync("three");
        long calls = bench.LaneCalls - before;

        await Assert.That(calls).IsEqualTo(4L).Because(string.Join('\n', bench.Exchanges.Log.Skip((int)mark)));
        await Assert.That(bench.Exchanges.Count("read_workflow_snapshots_v1") - snapshots).IsEqualTo(0L);
        await Assert.That(await bench.CountAsync("SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1")).IsEqualTo(0L);
        before = bench.LaneCalls;
        await bench.RunDirectToEndAsync("bare");
        await Assert.That(bench.LaneCalls - before).IsEqualTo(2L);
    }

    /// <summary>
    /// A pure node adds no exchange. A run with a job and six pure nodes after it sends the same kernel calls as a run
    /// with the job alone: two lane calls and nothing else.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("pure-nodes", CountHost.Embedded)]
    public async Task SixPureNodesAddNoExchange()
    {
        await using var bench = await CountBench.StartAsync();
        await bench.RunToEndAsync("bare");
        long calls = bench.KernelCalls;
        long lanes = bench.LaneCalls;
        await bench.RunDirectToEndAsync("bare");
        long bare = bench.KernelCalls - calls;
        calls = bench.KernelCalls;
        await bench.RunDirectToEndAsync("pure6");

        await Assert.That(bench.KernelCalls - calls - bare).IsEqualTo(0L);
        await Assert.That(bench.LaneCalls - lanes).IsEqualTo(4L);
    }

    /// <summary>
    /// A compensable job commits in one exchange, and in two when an external evidence provider reads before the commit.
    /// The completion of a job is its lane calls after the claim of its step, plus the reads of the provider.
    /// </summary>
    /// <param name="evidence">True to host an external evidence provider that reads from the store.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [CountGate("compensable-job", CountHost.Embedded)]
    public async Task ACompensableJobCommitsInOneExchangeAndInTwoWithAnEvidenceProvider(bool evidence)
    {
        await using var bench = await CountBench.StartAsync(evidence: evidence);
        await bench.RunToEndAsync("comp");
        long lanes = bench.LaneCalls;
        long reads = bench.Exchanges.Count("/*evidence*/");
        long mark = bench.Exchanges.Exchanges;
        await bench.RunDirectToEndAsync("comp");
        long completion = bench.LaneCalls - lanes - 1 + (bench.Exchanges.Count("/*evidence*/") - reads);

        await Assert.That(completion).IsEqualTo(evidence ? 2L : 1L).Because(string.Join('\n', bench.Exchanges.Log.Skip((int)mark)));
        await Assert.That(await bench.CountAsync("SELECT count(*) FROM bifrost_server.workflow_compensation_ledger AS l JOIN bifrost_server.workflow_run AS r ON r.run_id = l.run_id WHERE r.tenant = $1"))
            .IsEqualTo(evidence ? 2L : 0L);
    }

    /// <summary>
    /// A signal that comes while the step runs is buffered in one exchange, and each further one takes one more. The
    /// first of them is the early signal of the design, which is sent with no proposal and so needs no snapshot.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("buffered-signal-chain", CountHost.Embedded)]
    public async Task AnEarlySignalAndEachFurtherBufferedSignalTakeOneExchange()
    {
        await using var bench = await CountBench.StartAsync();
        var held = await bench.StartAsync("signal", CountBench.HeldInput);
        await bench.HeldEntered.WaitAsync(bench.Token);
        await bench.WarmAsync(held);

        for (int index = 0; index < 3; index++)
        {
            long mark = bench.OperationCalls;
            var buffered = await bench.Coordinator.DeliverSignalAsync(held.Identity, bench.Signal("early-" + index), JsonSerializer.SerializeToElement(index), "caller");

            await Assert.That(buffered.Status).IsEqualTo(DurableSignalDeliveryStatus.Buffered);
            await Assert.That(bench.OperationCalls - mark).IsEqualTo(1L).Because("signal " + index + ": " + bench.OperationLog(mark));
        }
    }

    /// <summary>A step that ends in a wait enters it in the one exchange of the wait registration. The run sends the start call and no hand-off or finish call.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("wait-entry", CountHost.Embedded)]
    public async Task AStepEntersAWaitInOneExchange()
    {
        await using var bench = await CountBench.StartAsync();
        var first = await bench.StartAsync("signal");
        await bench.WaitForStatusAsync(first.Receipt.Scope, "Waiting");
        await bench.WaitForReleasedSlotsAsync();
        long registrations = bench.Exchanges.Count("register_wait_v1(");
        long handOffs = bench.FinishCalls - bench.Exchanges.Count("advance_leases_v2(");
        long starts = bench.Exchanges.Count("advance_leases_v2(");
        long mark = bench.Exchanges.Exchanges;
        var second = await bench.StartWithFreeSlotsAsync("signal");
        await bench.WaitForStatusAsync(second.Receipt.Scope, "Waiting");
        await bench.WaitForReleasedSlotsAsync();

        await Assert.That(bench.Exchanges.Count("register_wait_v1(") - registrations).IsEqualTo(1L);
        await Assert.That(bench.Exchanges.Count("advance_leases_v2(") - starts).IsEqualTo(1L);
        await Assert.That(bench.FinishCalls - bench.Exchanges.Count("advance_leases_v2(") - handOffs).IsEqualTo(0L)
            .Because(string.Join('\n', bench.Exchanges.Log.Skip((int)mark).Select(static line => line.Length <= 120 ? line : line[..120])));
    }

    /// <summary>A signal and an approval for a run that waits take two exchanges each: the snapshot and the apply. A cold and a warm host both take two.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("approval-or-signal", CountHost.Embedded)]
    public async Task ASignalAndAnApprovalForAWaitingRunTakeTwoExchangesEach()
    {
        await using var bench = await CountBench.StartAsync();
        for (int round = 0; round < 2; round++)
        {
            var waiting = await bench.StartAsync("signal");
            await bench.WaitForStatusAsync(waiting.Receipt.Scope, "Waiting");
            if (round == 0)
            {
                await bench.WarmAsync(waiting);
            }

            long mark = bench.OperationCalls;
            var delivered = await bench.Coordinator.DeliverSignalAsync(waiting.Identity, bench.Signal("go-" + round), JsonSerializer.SerializeToElement(5), "caller");
            await Assert.That(delivered.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
            await Assert.That(bench.OperationCalls - mark).IsEqualTo(2L).Because("signal, round " + round + ": " + bench.OperationLog(mark));
            await bench.WaitForStatusAsync(waiting.Receipt.Scope, "Succeeded");

            var asked = await bench.StartAsync("approval");
            var inspection = bench.Services.GetRequiredService<IWorkflowInspectionSource>();
            var pending = await WaitForPendingApprovalAsync(inspection, bench.Tenant, asked.Receipt.Scope, bench.Token);
            mark = bench.OperationCalls;
            var decided = await bench.Coordinator.DecideApprovalAsync(
                asked.Identity,
                pending.CursorId,
                new WorkflowApprovalDecision(Guid.NewGuid(), "manager-user", true, new HashSet<string>(StringComparer.Ordinal) { "orders.approve" }),
                bench.Token);
            await Assert.That(decided.Receipt).IsNotNull();
            await Assert.That(bench.OperationCalls - mark).IsEqualTo(2L).Because("approval, round " + round + ": " + bench.OperationLog(mark));
            await bench.WaitForStatusAsync(asked.Receipt.Scope, "Succeeded");
        }
    }

    /// <summary>
    /// A signal that loses one race takes three exchanges: the send with no proposal that answers <c>WaitingForDecision</c>
    /// with a snapshot, the apply that answers <c>Stale</c> and the apply that wins. The race is made at an exact point:
    /// when the first send has returned, another session moves the revision of the run. The control is the signal that
    /// loses no race, which takes two.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("lost-race", CountHost.Embedded)]
    public async Task ASignalThatLosesOneRaceTakesThreeExchanges()
    {
        await using var bench = await CountBench.StartAsync();
        var calm = await bench.StartAsync("signal2");
        await bench.WaitForStatusAsync(calm.Receipt.Scope, "Waiting");
        await bench.WarmAsync(calm);
        long before = bench.OperationCalls;
        await bench.Coordinator.DeliverSignalAsync(calm.Identity, bench.Signal("calm"), JsonSerializer.SerializeToElement(5), "caller");
        await Assert.That(bench.OperationCalls - before).IsEqualTo(2L);

        var raced = await bench.StartAsync("signal2");
        await bench.WaitForStatusAsync(raced.Receipt.Scope, "Waiting");
        var winner = bench.Services.GetRequiredService<DurableCoordinator>();
        int won = 0;
        bench.Operations.AfterEachExchange(text =>
        {
            if (text.Contains("apply_wait_inputs_v1(", StringComparison.Ordinal) && Interlocked.Exchange(ref won, 1) == 0)
            {
                var result = winner.DeliverSignalAsync(raced.Identity, bench.Signal("winner"), JsonSerializer.SerializeToElement(1), "caller").GetAwaiter().GetResult();
                if (result.Status != DurableSignalDeliveryStatus.Consumed)
                {
                    throw new InvalidOperationException("The winner of the race did not consume its signal: " + result.Status);
                }
            }
        });
        long mark = bench.OperationCalls;
        var delivered = await bench.Coordinator.DeliverSignalAsync(raced.Identity, bench.Signal("raced"), JsonSerializer.SerializeToElement(5), "caller");
        long sent = bench.OperationCalls - mark;
        bench.Operations.AfterEachExchange(null);

        await Assert.That(Volatile.Read(ref won)).IsEqualTo(1);
        await Assert.That(delivered.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
        await Assert.That(sent).IsEqualTo(3L).Because(bench.OperationLog(mark));
    }

    /// <summary>
    /// A child that ends, or the last arm of a fork, settles in one exchange, the lane finish that carries its side record.
    /// The wake of the parent takes two more: the snapshot and the apply. The window starts when the held job is released
    /// and ends when the parent has succeeded.
    /// </summary>
    /// <param name="shape">The workflow whose parent waits: a child call or a fork with one job arm.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("parent")]
    [Arguments("fork-mixed")]
    [CountGate("settle-child-or-arm", CountHost.Embedded)]
    public async Task AChildOrTheLastArmSettlesInOneExchangeAndTheParentWakesInTwo(string shape)
    {
        await using var bench = await CountBench.StartAsync();
        await bench.RunToEndAsync(shape);
        var run = await bench.StartAsync(shape, shape == "parent" ? CountBench.HeldInput - 1 : CountBench.HeldInput);
        await bench.HeldEntered.WaitAsync(bench.Token);
        long finishes = bench.FinishCalls;
        long wakes = bench.Exchanges.Count("read_workflow_snapshots_v1(") + bench.Exchanges.Count("apply_wait_inputs_v1(");
        long mark = bench.Exchanges.Exchanges;
        bench.ReleaseHeld();
        await bench.WaitForStatusAsync(run.Receipt.Scope, "Succeeded");

        await Assert.That(bench.FinishCalls - finishes).IsEqualTo(1L).Because(shape + ": " + string.Join('\n', bench.Exchanges.Log.Skip((int)mark)));
        await Assert.That(bench.Exchanges.Count("read_workflow_snapshots_v1(") + bench.Exchanges.Count("apply_wait_inputs_v1(") - wakes).IsEqualTo(2L);
    }

    /// <summary>
    /// A step into another pool takes one exchange when the target has room: the cross-pool hand-off, which also grants the
    /// lease of the next step, so no claim follows. When the target has no room the hand-off is still one exchange, and
    /// one claim follows when a place frees. The control queues the first step in both cases by holding the local slots until admission.
    /// </summary>
    /// <param name="room">True when the target pool has a free place.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    [CountGate("cross-pool-step", CountHost.Embedded)]
    public async Task AStepIntoAnotherPoolTakesOneExchangeAndOneClaimOnlyWithoutRoom(bool room)
    {
        await using var bench = await CountBench.StartAsync(otherPoolCapacity: 1);
        await bench.RunToEndAsync("cross");
        if (!room)
        {
            await bench.StartAsync("solo-other", CountBench.HeldOtherInput);
            await bench.HeldOtherEntered.WaitAsync(bench.Token);
        }

        long handOffs = bench.Exchanges.Count("hand_off_cross_pool_v1(");
        long claims = bench.QueueClaimCalls;
        long mark = bench.Exchanges.Exchanges;
        var run = await bench.StartQueuedAsync("cross");
        if (room)
        {
            await bench.WaitForStatusAsync(run.Receipt.Scope, "Succeeded");
        }
        else
        {
            await bench.WaitForHandOffAsync(handOffs + 1);
            bench.ReleaseHeldOther();
            await bench.WaitForStatusAsync(run.Receipt.Scope, "Succeeded");
        }

        await Assert.That(bench.Exchanges.Count("hand_off_cross_pool_v1(") - handOffs).IsEqualTo(1L).Because(string.Join('\n', bench.Exchanges.Log.Skip((int)mark)));
        await Assert.That(bench.QueueClaimCalls - claims).IsEqualTo(room ? 1L : 2L);
    }

    private const double BenchmarkRunsPerSecond = 4000.0;

    private static readonly System.Text.RegularExpressions.Regex TimedLoopStatement =
        new(@"wolverine_|stamp_held_settlements_v1|claim_due_waits_v1|claim_expired_leases_v2|claim_queued_leases_v2|SELECT MIN\(wq\.not_before\)" +
            @"|SELECT l\.payload::text\s+FROM bifrost_allocation\.supervisor_launch AS l\s+JOIN bifrost_allocation\.intent" +
            @"|SELECT wq\.pool,\s+wq\.queued_seq,\s+wq\.invocation_id,\s+wr\.tenant,[\s\S]*?FROM bifrost_server\.workflow_queue AS wq",
            System.Text.RegularExpressions.RegexOptions.CultureInvariant);

    private static readonly System.Text.RegularExpressions.Regex FirstDeadlinePage =
        new(@"SELECT p\.dispatch_deadline, p\.position, p\.tenant,[^;]+?FROM bifrost_allocation\.workflow_pending AS p\s+WHERE p\.dispatch_deadline <=",
            System.Text.RegularExpressions.RegexOptions.CultureInvariant);

    /// <summary>Long projections put the poll function beyond the diagnostic log cutoff. A productive queue claim counts as work.</summary>
    [Test]
    public async Task BatchCountsWholePollCommandsAndChargesProductiveClaims()
    {
        using var counter = new ExchangeCounter();
        var logger = counter.CreateLogger("Npgsql.Command");
        foreach (var command in new[]
        {
            WorkflowKernel.ClaimExpiredLeasesCallSql,
            WorkflowKernel.ClaimQueuedLeasesCallSql,
            WorkflowKernel.ClaimQueuedLeasesCallSql,
            WorkflowKernel.AdvanceLeasesCallSql,
        })
        {
            logger.LogInformation("Command execution completed: {Command}", command);
        }

        var snapshot = counter.Snapshot();
        await Assert.That(snapshot.Length).IsEqualTo(4);
        await Assert.That(snapshot.Count(TimedLoopStatement.IsMatch)).IsEqualTo(3);
        var window = BatchWindow(snapshot, 1);
        await Assert.That(window.Sent).IsEqualTo(4L);
        await Assert.That(window.Timed).IsEqualTo(2L);

        var sweep = BatchWindow(
        [
            "SELECT clock_timestamp()",
            "SELECT p.dispatch_deadline, p.position, p.tenant, p.dispatch_scope FROM bifrost_allocation.workflow_pending AS p WHERE p.dispatch_deadline <= $1",
            "SELECT wq.pool,\n wq.queued_seq,\n wq.invocation_id,\n wr.tenant, wr.scope FROM bifrost_server.workflow_queue AS wq",
            "SELECT l.payload::text\nFROM bifrost_allocation.supervisor_launch AS l\nJOIN bifrost_allocation.intent AS i ON i.work_id = l.work_id",
            "SELECT clock_timestamp()",
        ], 0);
        await Assert.That(sweep.Sent - sweep.Timed).IsEqualTo(1L);
    }

    /// <summary>The deadline sweeper samples one cutoff per first page. Any extra clock reads count in full.</summary>
    private static (long Sent, long Timed) BatchWindow(ReadOnlySpan<string> commands, long productiveClaims)
    {
        int deadlines = 0;
        int cutoffs = 0;
        int polls = 0;
        foreach (string command in commands)
        {
            if (TimedLoopStatement.IsMatch(command))
            {
                polls++;
            }
            else if (FirstDeadlinePage.IsMatch(command))
            {
                deadlines++;
            }
            else if (command.TrimEnd().EndsWith("SELECT clock_timestamp()", StringComparison.Ordinal))
            {
                cutoffs++;
            }
        }

        return (commands.Length, polls + deadlines + Math.Min(deadlines, cutoffs) - productiveClaims);
    }

    private static readonly SemaphoreSlim BatchGate = new(1, 1);
    private static BatchMeasure? batchResult;

    /// <summary>Gives the one measurement of the batch to the five jobs that read it. The first case runs it, and the others wait for it.</summary>
    private static async Task<BatchMeasure> ThreeStepBatchAsync()
    {
        await BatchGate.WaitAsync();
        try
        {
            return batchResult ??= await MeasureThreeStepBatchAsync();
        }
        finally
        {
            BatchGate.Release();
        }
    }

    /// <summary>
    /// Runs a batch of 2,048 runs of three steps on the embedded host once, and measures what the five jobs of this batch
    /// need: statements, WAL, HOT updates, sequential scans and allocator rows. The supervisor polls every second, so its
    /// poll is a small part of the statements, as it is in the benchmark at 4,000 runs a second.
    /// </summary>
    /// <remarks>
    /// The timed loops (the supervisor and outbox polls and the deadline sweeper) send a fixed number of statements each
    /// second, whatever the number of runs. A batch on a loaded host takes longer and so sends more of them, which made the
    /// figure depend on wall time. The loop statements are therefore charged at the rate of the benchmark: their count for
    /// each second, divided by 4,000 runs. Queue polls that return work and all lane claims count in full. The pool
    /// counters distinguish them from empty timer polls that execute exactly the same SQL.
    /// </remarks>
    private static async Task<BatchMeasure> MeasureThreeStepBatchAsync()
    {
        const int warmup = 64;
        const int measured = 2048;
        await using var bench = await CountBench.StartAsync(maxInFlight: 128, pollInterval: TimeSpan.FromSeconds(1));
        await bench.StartManyAsync("three", warmup, 0);
        await bench.WaitForSucceededAsync(warmup);
        await bench.ExecuteAsync("VACUUM ANALYZE");
        await bench.ExecuteAsync("CHECKPOINT");
        var before = await bench.ReadTableStatsAsync(warmup * 3L);
        var writesBefore = await bench.ReadWritesAsync();
        string lsn = await bench.ReadLsnAsync();
        int start = bench.Exchanges.Snapshot().Length;
        long claims = bench.QueueClaimCalls;
        var elapsed = System.Diagnostics.Stopwatch.StartNew();

        await bench.StartManyAsync("three", measured, warmup);
        await bench.WaitForSucceededAsync(warmup + measured);
        double seconds = Math.Max(elapsed.Elapsed.TotalSeconds, 1.0);
        var end = bench.Exchanges.Snapshot();
        var (sent, timed) = BatchWindow(end.AsSpan(start), bench.QueueClaimCalls - claims);
        long wal = await bench.WalSinceAsync(lsn);
        var after = await bench.ReadTableStatsAsync(minimumUpdates: before.Updates + (measured * 3L));
        var writesAfter = await bench.ReadWritesAsync();
        string tables = string.Join(", ", writesAfter
            .Select(pair => (pair.Key, Delta: pair.Value - writesBefore.GetValueOrDefault(pair.Key)))
            .Where(item => item.Delta > 0)
            .OrderByDescending(item => item.Delta)
            .Take(8)
            .Select(item => item.Key + "=" + item.Delta));
        double hot = (double)(after.HotUpdates - before.HotUpdates) / (after.Updates - before.Updates);
        double perRun = ((double)(sent - timed) / measured) + (timed / seconds / BenchmarkRunsPerSecond);
        var result = new BatchMeasure(perRun, (double)wal / measured, hot, after.SeqScans - before.SeqScans, after.IntentInserts - before.IntentInserts, string.Empty);
        return result with
        {
            Detail = string.Create(
                CultureInfo.InvariantCulture,
                $"statements/run={result.StatementsPerRun:F4} (sent={sent}, timed-loop={timed} in {seconds:F1} s) wal/run={result.WalPerRun:F1} hot={hot:F4} seq={result.SeqScans} intents={result.IntentInserts} writes: {tables}"),
        };
    }

    /// <summary>A batch of 2,048 three-step runs sends at most 0.20 statements for each run.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [NotInParallel]
    [CountGate("statements-per-run", CountHost.Embedded)]
    public async Task AnEmbeddedBatchOfThreeStepRunsSendsAtMostATenthOfAStatementForEachFiveRuns()
    {
        var batch = await ThreeStepBatchAsync();
        await Assert.That(batch.StatementsPerRun).IsLessThanOrEqualTo(0.20).Because(batch.Detail);
    }

    /// <summary>
    /// The staged dispatch and the run origin store no operation key when the key is the invocation id in its <c>N</c>
    /// form, which keeps each run row and checkpoint smaller (DR-15). A key that an author wrote is stored and read back,
    /// and a key that the record does not store reads back as the invocation id.
    /// </summary>
    /// <remarks>Control: the same record with an authored key keeps its <c>k</c> property.</remarks>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task AStagedDispatchStoresAnOperationKeyOnlyWhenItIsNotTheInvocationId()
    {
        Guid invocation = Guid.CreateVersion7();
        string usual = invocation.ToString("N");
        foreach (string key in new[] { usual, "orders:west-01" })
        {
            string staged = JsonSerializer.Serialize(
                new EmbeddedKernelStagedDispatch(Guid.CreateVersion7(), invocation, EmbeddedKernelStagedDispatch.CompactKey(invocation, key), "2026-12-18T00:00:00.0000000Z"),
                DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
            string origin = JsonSerializer.Serialize(
                new EmbeddedKernelRunOrigin(DateTimeOffset.UnixEpoch, "{}", FirstInvocationId: invocation, StoredFirstKey: EmbeddedKernelStagedDispatch.CompactKey(invocation, key)),
                DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);

            await Assert.That(staged.Contains("\"k\"", StringComparison.Ordinal)).IsEqualTo(key != usual).Because(staged);
            await Assert.That(origin.Contains("\"k\"", StringComparison.Ordinal)).IsEqualTo(key != usual).Because(origin);
            await Assert.That(JsonSerializer.Deserialize(staged, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch)!.OperationKey).IsEqualTo(key);
            await Assert.That(JsonSerializer.Deserialize(origin, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin)!.FirstOperationKey).IsEqualTo(key);
        }

        await Assert.That(new EmbeddedKernelStagedDispatch(Guid.CreateVersion7()).OperationKey).IsNull();
    }

    /// <summary>A batch of 2,048 three-step runs writes at most 4,750 WAL bytes for each run.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [NotInParallel]
    [CountGate("wal-bytes-per-run", CountHost.Embedded)]
    public async Task AnEmbeddedBatchOfThreeStepRunsWritesAtMost4750WalBytesForEachRun()
    {
        var batch = await ThreeStepBatchAsync();
        await Assert.That(batch.WalPerRun).IsLessThanOrEqualTo(4750.0).Because(batch.Detail);
    }

    /// <summary>At least 99% of the updates of <c>workflow_run</c> in the batch are HOT.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [NotInParallel]
    [CountGate("hot-ratio", CountHost.Embedded)]
    public async Task AnEmbeddedBatchOfThreeStepRunsKeepsAtLeast99PercentOfItsUpdatesHot()
    {
        var batch = await ThreeStepBatchAsync();
        await Assert.That(batch.Hot).IsGreaterThanOrEqualTo(0.99).Because(batch.Detail);
    }

    /// <summary>No sequential scan reads <c>workflow_run</c> during the batch.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [NotInParallel]
    [CountGate("seq-scans", CountHost.Embedded)]
    public async Task AnEmbeddedBatchOfThreeStepRunsScansWorkflowRunSequentiallyNever()
    {
        var batch = await ThreeStepBatchAsync();
        await Assert.That(batch.SeqScans).IsEqualTo(0L).Because(batch.Detail);
    }

    /// <summary>No run of the batch writes an allocator intent row.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [NotInParallel]
    [CountGate("allocator-rows", CountHost.Embedded)]
    public async Task AnEmbeddedBatchOfThreeStepRunsWritesNoAllocatorIntentRow()
    {
        var batch = await ThreeStepBatchAsync();
        await Assert.That(batch.IntentInserts).IsEqualTo(0L).Because(batch.Detail);
    }

    /// <summary>
    /// The WAL that a fork writes for each further arm does not grow with the number of arms: one small row for each arm
    /// settles, and no arm rewrites the states of the others. The cost of an arm between 8 and 32 arms is at most 1.25
    /// times its cost between 2 and 8 arms. A design that rewrote all arm states for each arm would cost four times more.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [NotInParallel]
    [CountGate("fork-wal", CountHost.Embedded)]
    public async Task TheWalOfAForkArmDoesNotGrowWithTheNumberOfArms()
    {
        await using var bench = await CountBench.StartAsync(maxInFlight: 64);
        foreach (string shape in (string[])["fork2", "fork8", "fork32"])
        {
            await bench.RunToEndAsync(shape);
        }

        var perRun = new Dictionary<string, double>(StringComparer.Ordinal);
        foreach (string shape in (string[])["fork2", "fork8", "fork32"])
        {
            string lsn = await bench.ReadLsnAsync();
            for (int round = 0; round < 4; round++)
            {
                await bench.RunToEndAsync(shape);
            }

            perRun[shape] = await bench.WalSinceAsync(lsn) / 4.0;
        }

        double small = (perRun["fork8"] - perRun["fork2"]) / 6;
        double large = (perRun["fork32"] - perRun["fork8"]) / 24;
        await Assert.That(large / small).IsLessThanOrEqualTo(1.25).Because(
            string.Create(CultureInfo.InvariantCulture, $"wal/run fork2={perRun["fork2"]:F0} fork8={perRun["fork8"]:F0} fork32={perRun["fork32"]:F0}; per arm {small:F0} then {large:F0}"));
    }

    /// <summary>
    /// A host with nothing to do sends none of the statements that this stack adds: no snapshot read, no wait call, no
    /// relay claim, no program read. The statements that v4.1.0 already sent, which are the poll of the supervisor and the
    /// queues of Wolverine, are counted in the message of the case. The window is one second after the host has settled its
    /// last run: it is the shortest time in which a poll that is not elided shows, because an absence has no event to wait for.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("idle-statements", CountHost.Embedded)]
    public async Task AnIdleEmbeddedHostSendsNoStatementOfTheNewProtocol()
    {
        await using var bench = await CountBench.StartAsync(pollInterval: TimeSpan.FromMilliseconds(200));
        await bench.RunToEndAsync("three");
        await Task.Delay(TimeSpan.FromMilliseconds(1500), bench.Token);
        long before = bench.Exchanges.Exchanges;
        long added = bench.Exchanges.CountMatching(NewProtocolCall);
        await Task.Delay(TimeSpan.FromMilliseconds(1000), bench.Token);

        await Assert.That(bench.Exchanges.CountMatching(NewProtocolCall) - added).IsEqualTo(0L)
            .Because($"{bench.Exchanges.Exchanges - before} statements in the idle second, of the kinds of v4.1.0");
    }

    /// <summary>
    /// A start reads the same number of shared buffers with 10,000 run-ready and overdue timer rows in its pool as with
    /// none. The rows are of the kinds that the partial index of the due waits holds, so the start, which reads the
    /// other partial index, must not meet them.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [CountGate("admission-buffers", CountHost.Embedded)]
    public async Task TenThousandDueRowsAddNoBufferToAStart()
    {
        await using var bench = await CountBench.StartAsync();
        string pool = "adm-" + Guid.NewGuid().ToString("N")[..8];
        await using var session = await bench.Observer.OpenConnectionAsync();
        await CountGates.StartBuffersAsync(session, pool, "warm");
        long empty = await CountGates.StartBuffersAsync(session, pool, "empty");
        await CountGates.AddDueRowsAsync(session, pool, 10_000);
        long loaded = await CountGates.StartBuffersAsync(session, pool, "loaded");

        await Assert.That(loaded - empty).IsEqualTo(0L).Because($"buffers with no rows {empty}, with 10,000 rows {loaded}");
    }

    private static CompiledService CompileCountGatesService()
    {
        var definition = Service.Create(CountService);
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var work = definition.Job("work", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kcg.work.handler");

        var other = definition.Job("other", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("kcg.other.handler");
        definition.Workflow("cross", 1, number)
            .Dispatch("s1", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "s2"))
            .Dispatch("s2", other, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "done"))
            .End("done");
        definition.Workflow("solo-other", 1, number)
            .Dispatch("s1", other, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "done"))
            .End("done");
        definition.Workflow("bare", 1, number)
            .Dispatch("s1", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "done"))
            .End("done");
        definition.Workflow("three", 1, number)
            .Dispatch("s1", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "s2"))
            .Dispatch("s2", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "s3"))
            .Dispatch("s3", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "done"))
            .End("done");

        var pure = definition.Workflow("pure6", 1, number)
            .Dispatch("s1", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "p1"));
        for (int index = 1; index <= 6; index++)
        {
            pure.Step("p" + index, "kcp.bump", KcpBump, index == 6 ? "done" : "p" + (index + 1));
        }

        pure.End("done");
        definition.Workflow("comp", 1, number)
            .Dispatch(
                "s1",
                work,
                d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "done"),
                p => p.Compensate("undo", "kcp.undo", KcpUndo))
            .End("done");
        definition.Workflow("signal", 1, number)
            .Dispatch("s1", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "gate"))
            .Signal("gate", "saga.resume", number, "kcp.sig", KcpSignal, signaled: "done")
            .End("done");
        definition.Workflow("signal-first", 1, number)
            .Signal("gate", "saga.resume", number, "kcp.sig", KcpSignal, signaled: "done")
            .End("done");
        definition.Workflow("signal2", 1, number)
            .Dispatch("s1", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "gate"))
            .Signal("gate", "saga.resume", number, "kcp.sig", KcpSignal, signaled: "gate2")
            .Signal("gate2", "saga.resume", number, "kcp.sig", KcpSignal, signaled: "done")
            .End("done");
        definition.Workflow("approval", 1, number)
            .Dispatch("s1", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "gate"))
            .Approval("gate", "orders.approve", "after", "done")
            .Step("after", "kcp.bump", KcpBump, "done")
            .End("done");
        var leaf = definition.Workflow("leaf", 1, number)
            .Dispatch("leaf-step", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "leaf-done"))
            .End("leaf-done");
        definition.Workflow("parent", 1, number)
            .Subworkflow("call", leaf, "kcp.child.in", KcpChildIn, "kcp.child.out", KcpChildOut, next: "done")
            .End("done");
        definition.Workflow("fork-mixed", 1, number)
            .Fork("split", "z-arm", "a-arm")
            .Step("z-arm", "kcp.z", ForkZ, "join")
            .Dispatch("a-arm", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "join"))
            .JoinAll("join", "done", "kcp.merge.mixed", Merge, "z-arm", "a-arm")
            .End("done");
        definition.Workflow("comp-fork", 1, number)
            .Dispatch(
                "s1",
                work,
                d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "split"),
                p => p.Compensate("undo", "kcp.undo", KcpUndo))
            .Fork("split", "z-arm", "a-arm")
            .Step("z-arm", "kcp.z", ForkZ, "join")
            .Dispatch("a-arm", work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "join"))
            .JoinAll("join", "done", "kcp.merge.mixed", Merge, "z-arm", "a-arm")
            .End("done");
        foreach (int width in (int[])[2, 8, 32])
        {
            string[] arms = [.. Enumerable.Range(0, width).Select(static index => $"arm-{index:D2}")];
            var fork = definition.Workflow("fork" + width, 1, number).Fork("split", arms);
            foreach (string arm in arms)
            {
                fork.Dispatch(arm, work, d => d.Request("kcp.id", KCompIdentity).Deadline("kcp.dl", KCompMaxDeadline).OnSuccess("kcp.rep", KCompReplace, "join"));
            }

            fork.JoinAll("join", "done", "kcp.merge.sum", KcpSum, arms).End("done");
        }

        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }

    /// <summary>
    /// Kernel calls of a foreground run. The pool scans due waits and expired leases on a timer.
    /// Count queued claims separately because a poll can also pick up the run under test.
    /// </summary>
    private static readonly System.Text.RegularExpressions.Regex KernelCall =
        new(@"bifrost_server\.(?!(?:stamp_held_settlements|claim_due_waits|claim_expired_leases|claim_queued_leases)_v)[a-z_]+_v[0-9]+\(", System.Text.RegularExpressions.RegexOptions.Compiled);

    /// <summary>
    /// The services of the host, except its kernel service. A coordinator on these services finds no pool kernel, so each wait call
    /// that it makes goes through its own data source and is counted there, and the lanes of the host add nothing to the count.
    /// </summary>
    private sealed class WithoutThePoolKernel(IServiceProvider inner) : IServiceProvider
    {
        public object? GetService(Type serviceType) =>
            serviceType == typeof(EmbeddedWorkflowKernelService) ? null : inner.GetService(serviceType);
    }

    private sealed record BatchMeasure(double StatementsPerRun, double WalPerRun, double Hot, long SeqScans, long IntentInserts, string Detail);

    private sealed record TableStats(long SeqScans, long Updates, long HotUpdates, long IntentInserts);

    private sealed record CountRun(WorkflowStartReceipt Receipt, WorkflowRunIdentity Identity);

    /// <summary>An external evidence provider: it reads from the store on the transaction that the host gives it.</summary>
    private sealed class ReadingEvidence : IDurableCompensationEvidence
    {
        public async ValueTask<string?> FindAppliedEffectAsync(NpgsqlTransaction transaction, OutcomeNotification proof, CancellationToken cancellationToken)
        {
            await using var command = new NpgsqlCommand("SELECT 'applied-' || $1::text /*evidence*/", transaction.Connection, transaction);
            command.Parameters.AddWithValue(proof.Address.InvocationId.ToString("N"));
            return (string?)await command.ExecuteScalarAsync(cancellationToken);
        }
    }

    /// <summary>A private database on the quiet instance, so that WAL positions and table statistics belong to the test.</summary>
    private sealed class CountDatabase : IAsyncDisposable
    {
        private readonly string admin;
        private readonly string name;

        private CountDatabase(string admin, string name, string connectionString)
        {
            this.admin = admin;
            this.name = name;
            this.ConnectionString = connectionString;
        }

        public string ConnectionString { get; }

        public static async Task<CountDatabase> CreateAsync()
        {
            string baseConnection = Environment.GetEnvironmentVariable("BIFROST_DURABLE_WAL_TEST_CONN")
                ?? Environment.GetEnvironmentVariable(ConnectionVariable)
                ?? throw new InvalidOperationException("Set BIFROST_DURABLE_WAL_TEST_CONN or BIFROST_ALLOCATION_TEST_CONN. A count gate that does not run is a failure.");
            string name = $"bifrost_cg_{Guid.NewGuid():N}";
            string admin = new NpgsqlConnectionStringBuilder(baseConnection) { Database = "postgres" }.ConnectionString;
            await using (var connection = new NpgsqlConnection(admin))
            {
                await connection.OpenAsync();
                await using var create = new NpgsqlCommand($"CREATE DATABASE \"{name}\"", connection);
                await create.ExecuteNonQueryAsync();
            }

            return new CountDatabase(admin, name, new NpgsqlConnectionStringBuilder(baseConnection) { Database = name }.ConnectionString);
        }

        public async ValueTask DisposeAsync()
        {
            NpgsqlConnection.ClearAllPools();
            await using var connection = new NpgsqlConnection(this.admin);
            await connection.OpenAsync();
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{this.name}\" WITH (FORCE)", connection);
            await drop.ExecuteNonQueryAsync();
        }
    }

    /// <summary>One embedded kernel host over the count service, whose data source counts its exchanges.</summary>
    private sealed class CountBench : IAsyncDisposable
    {
        private readonly CancellationTokenSource timeout = new(TimeSpan.FromSeconds(120));
        private readonly CountDatabase database;
        private readonly string prefix;
        private readonly IHost host;
        private readonly AsyncServiceScope scope;
        private int nextScope;
        private readonly TaskCompletionSource entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource enteredOther = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource releaseOther = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private CountBench(CountDatabase database, string prefix, ExchangeCounter.CountedSource exchanges, NpgsqlDataSource observer, IHost host)
        {
            this.database = database;
            this.prefix = prefix;
            this.Exchanges = exchanges;
            this.Observer = observer;
            this.host = host;
            this.scope = host.Services.CreateAsyncScope();
        }

        public CancellationToken Token => this.timeout.Token;

        public ExchangeCounter.CountedSource Exchanges { get; }

        /// <summary>Gets the data source of the coordinator that a case calls directly, so that only that call is counted.</summary>
        public ExchangeCounter.CountedSource Operations { get; private set; } = null!;

        /// <summary>Gets a coordinator of the host whose own exchanges go to <see cref="Operations"/>.</summary>
        public DurableCoordinator Coordinator { get; private set; } = null!;

        public NpgsqlDataSource Observer { get; }

        /// <summary>Gets the number of exchanges so far that called one of the lane functions of the kernel.</summary>
        public long LaneCalls => this.FinishCalls + this.QueueClaimCalls;

        public long QueueClaimCalls => this.Primary.QueueClaimExchanges + this.Other.QueueClaimExchanges;

        private EmbeddedWorkflowKernelService.EmbeddedPoolKernel Primary => this.Pool("kcg-pool-");

        private EmbeddedWorkflowKernelService.EmbeddedPoolKernel Other => this.Pool("kcg-other-");

        private EmbeddedWorkflowKernelService.EmbeddedPoolKernel Pool(string name) =>
            this.Services.GetRequiredService<EmbeddedWorkflowKernelService>().TryGetPoolKernel(name + this.prefix, out var pool)
                ? pool
                : throw new InvalidOperationException("The count bench has no kernel for " + name + this.prefix);

        /// <summary>Gets the number of exchanges so far that called a lane function that finishes or hands off a step, which excludes the claims.</summary>
        public long FinishCalls => FinishFunctions.Sum(function => this.Exchanges.Count(function));

        /// <summary>Gets the number of exchanges so far that called any function of the kernel.</summary>
        public long KernelCalls => this.Exchanges.CountMatching(KernelCall) + this.QueueClaimCalls;

        /// <summary>Gets the exchanges of the calls that a case makes through <see cref="Coordinator"/>, all of them on its own data source.</summary>
        public long OperationCalls => this.Operations.Exchanges;

        public string OperationLog(long since) => string.Join('\n', this.Operations.Log.Skip((int)since).Select(static line => line.Length <= 110 ? line : line[..110]));

        public WorkflowSignal Signal(string key) => new() { Name = "saga.resume", PayloadSchema = Schema, DeliveryKey = key };

        public string Tenant { get; private set; } = string.Empty;

        public string Documents => this.prefix + "doc";

        public IServiceProvider Services => this.scope.ServiceProvider;

        /// <summary>The input that makes the job wait until <see cref="ReleaseHeld"/>, so a case can act while a step runs.</summary>
        public const int HeldInput = 1000;

        /// <summary>Gets a task that ends when a held job has started.</summary>
        public Task HeldEntered => this.entered.Task;

        public void ReleaseHeld() => this.release.TrySetResult();

        /// <summary>The input that makes a job of the other pool wait until <see cref="ReleaseHeldOther"/>.</summary>
        public const int HeldOtherInput = 2000;

        /// <summary>Gets a task that ends when a held job of the other pool has started.</summary>
        public Task HeldOtherEntered => this.enteredOther.Task;

        public void ReleaseHeldOther() => this.releaseOther.TrySetResult();

        public static async Task<CountBench> StartAsync(
            Func<IServiceProvider, int, JobAttemptContext, CancellationToken, ValueTask<int>>? work = null,
            bool evidence = false,
            int maxInFlight = 8,
            int otherPoolCapacity = 8,
            TimeSpan? pollInterval = null,
            TimeProvider? clock = null,
            Func<BindingReference, ImmutableArray<JsonElement>, WorkflowActivationContext, JsonElement>? bindings = null,
            Action<IServiceCollection>? services = null,
            Action<IServiceCollection>? lateServices = null)
        {
            CountBench? self = null;
            work ??= async (_, input, _, token) =>
            {
                if (input == HeldInput && self is { } held)
                {
                    held.entered.TrySetResult();
                    await held.release.Task.WaitAsync(token);
                }

                return input + 1;
            };

            var database = await CountDatabase.CreateAsync();
            var counted = ExchangeCounter.Open(database.ConnectionString);
            var observer = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(database.ConnectionString) { Options = "-c enable_seqscan=off" }.ConnectionString);
            string prefix = "kcg" + Guid.NewGuid().ToString("N")[..12];
            string tenant = "tenant-" + prefix;
            var service = CompileCountGatesService();
            var host = BuildKernelCompositionHost(
                counted.DataSource,
                service,
                prefix,
                tenant,
                "kcg-pool-" + prefix,
                useWorkflowKernel: true,
                bindings ?? InvokeCompositionProtocolBindings,
                [
                    ("work", work),
                    ("other", async (_, input, _, token) =>
                    {
                        if (input == HeldOtherInput && self is { } held)
                        {
                            held.enteredOther.TrySetResult();
                            await held.releaseOther.Task.WaitAsync(token);
                        }

                        return input + 1;
                    }),
                ],
                maxInFlight,
                evidence: evidence ? new ReadingEvidence() : null,
                history: false,
                jobPool: name => name == "other" ? ("kcg-other-" + prefix, otherPoolCapacity) : null,
                pollInterval: pollInterval,
                clock: clock,
                services: services,
                lateServices: lateServices);
            var bench = new CountBench(database, prefix, counted, observer, host) { Tenant = tenant };
            self = bench;
            bench.Operations = ExchangeCounter.Open(database.ConnectionString);
            bench.Coordinator = new DurableCoordinator(
                new WorkflowTransactions(
                    bench.Operations.DataSource,
                    host.Services.GetRequiredService<DurableRecordStore>(),
                    new WithoutThePoolKernel(host.Services),
                    host.Services.GetRequiredService<ILogger<WorkflowTransactions>>()),
                host.Services.GetRequiredService<PostgresAllocator>(),
                host.Services.GetRequiredService<WorkflowActivationCatalog>(),
                host.Services.GetRequiredService<DurableDispatchRoutes>());
            try
            {
                await host.Services.MigrateBifrostWorkflowStorageAsync(bench.Token);
                await host.StartAsync(bench.Token);
                return bench;
            }
            catch
            {
                await bench.DisposeAsync();
                throw;
            }
        }

        /// <summary>Hold the local slots through admission so the first step has to claim from the queue.</summary>
        public async Task<CountRun> StartQueuedAsync(string workflow)
        {
            var tracker = this.Primary.SlotTracker;
            int capacity = tracker.MaxInFlight;
            int held = 0;
            try
            {
                while (held < capacity)
                {
                    held += tracker.TryReserve(capacity - held);
                    if (held < capacity)
                    {
                        await Task.Delay(1, this.Token);
                    }
                }

                return await this.StartAsync(workflow);
            }
            finally
            {
                tracker.Release(held);
            }
        }

        public async Task<CountRun> StartAsync(string workflow, int input = 1)
        {
            var runs = this.scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<int>(CountService, workflow, 1, Schema);
            string key = workflow + "-" + Interlocked.Increment(ref this.nextScope).ToString(CultureInfo.InvariantCulture);
            var accepted = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, input, key, this.Token);
            var receipt = accepted.Receipt;
            var identity = new WorkflowRunIdentity(receipt.Tenant, receipt.Scope, receipt.Generation, new VersionedKey(receipt.Workflow, receipt.Version), receipt.GraphDigest)
            {
                ActivationId = receipt.ActivationId,
            };
            return new CountRun(receipt, identity);
        }

        /// <summary>Reserve the admission window only. Once the start has committed, the pool can reclaim work normally.</summary>
        public async Task<CountRun> StartWithFreeSlotsAsync(string workflow)
        {
            using var hold = await this.HoldPoolSweepsAsync();
            await this.WaitForReleasedSlotsAsync();
            return await this.StartAsync(workflow);
        }

        public async Task RunDirectToEndAsync(string workflow) =>
            await this.WaitForEndAsync(await this.StartWithFreeSlotsAsync(workflow));

        public async Task RunToEndAsync(string workflow) =>
            await this.WaitForEndAsync(await this.StartAsync(workflow));

        private async Task WaitForEndAsync(CountRun started)
        {
            await this.WaitForStatusAsync(started.Receipt.Scope, "Succeeded");
            await this.WaitForReleasedSlotsAsync();
        }

        public Task<IDisposable> HoldPoolSweepsAsync() =>
            this.Services.GetRequiredService<EmbeddedWorkflowKernelService>().HoldPoolSweepsAsync(this.Token);

        public async Task WaitForReleasedSlotsAsync()
        {
            while (this.Primary.SlotTracker.InFlight != 0 || this.Other.SlotTracker.InFlight != 0)
            {
                await Task.Delay(1, this.Token);
            }
        }

        public async Task<Guid> PendingApprovalAsync(string runScope) =>
            (await WaitForPendingApprovalAsync(this.Services.GetRequiredService<IWorkflowInspectionSource>(), this.Tenant, runScope, this.Token)).CursorId;

        /// <summary>Makes the one-time probe of the store schema of the coordinator, so that no case counts it.</summary>
        public async Task WarmAsync(CountRun run) =>
            _ = await this.Coordinator.FindCallbackCursorAsync(run.Identity, "saga.resume", this.Token);

        public Task WaitForStatusAsync(string runScope, string status) =>
            WaitForKernelRunStatusAsync(this.Observer, this.Documents, this.Tenant, runScope, status, this.Token);

        public async Task<long> ExchangesDuringAsync(Func<Task> work)
        {
            long before = this.Exchanges.Exchanges;
            await work();
            return this.Exchanges.Exchanges - before;
        }

        public async Task WaitForHandOffAsync(long calls)
        {
            while (this.Exchanges.Count("hand_off_cross_pool_v1(") < calls)
            {
                await Task.Delay(10, this.Token);
            }
        }

        public async Task MoveRevisionAsync(string runScope)
        {
            await using var command = this.Observer.CreateCommand(
                "UPDATE bifrost_server.workflow_run SET revision = revision + 1 WHERE tenant = $1 AND scope = $2");
            command.Parameters.AddWithValue(this.Tenant);
            command.Parameters.AddWithValue(runScope);
            await command.ExecuteNonQueryAsync();
        }

        public async Task StartManyAsync(string workflow, int count, int firstIndex)
        {
            int next = -1;
            await Task.WhenAll(Enumerable.Range(0, 16).Select(async _ =>
            {
                for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
                {
                    await using var one = this.host.Services.CreateAsyncScope();
                    var runs = one.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                    var handle = new WorkflowHandle<int>(CountService, workflow, 1, Schema);
                    var result = await runs.StartAsync(handle, 1, workflow + "-many-" + (firstIndex + i).ToString(CultureInfo.InvariantCulture), this.Token);
                    if (result is not WorkflowStartResult<int>.Accepted)
                    {
                        throw new InvalidOperationException("A start was not accepted: " + result);
                    }
                }
            }));
        }

        public async Task WaitForSucceededAsync(long expected)
        {
            while (await this.CountAsync("SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND status = 'Succeeded'") < expected)
            {
                await Task.Delay(20, this.Token);
            }
        }

        public async Task ExecuteAsync(string sql)
        {
            await using var command = this.Observer.CreateCommand(sql);
            await command.ExecuteNonQueryAsync(this.Token);
        }

        public async Task<string> ReadLsnAsync()
        {
            await using var command = this.Observer.CreateCommand("SELECT pg_current_wal_insert_lsn()::text");
            return (string)(await command.ExecuteScalarAsync(this.Token))!;
        }

        public async Task<long> WalSinceAsync(string lsn)
        {
            await using var command = this.Observer.CreateCommand("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint");
            command.Parameters.AddWithValue(lsn);
            return (long)(await command.ExecuteScalarAsync(this.Token))!;
        }

        /// <summary>
        /// Reads the counters of <c>workflow_run</c> and the intent inserts. The counters of a session reach the view when the
        /// session ends or idles, so the read waits until the update counter has reached <paramref name="minimumUpdates"/>,
        /// which the caller knows from the work that it started.
        /// </summary>
        public async Task<TableStats> ReadTableStatsAsync(long minimumUpdates = 0)
        {
            TableStats? previous = null;
            while (true)
            {
                await using var command = this.Observer.CreateCommand(
                    """
                    SELECT (SELECT seq_scan FROM pg_stat_user_tables WHERE schemaname = 'bifrost_server' AND relname = 'workflow_run'),
                           (SELECT n_tup_upd FROM pg_stat_user_tables WHERE schemaname = 'bifrost_server' AND relname = 'workflow_run'),
                           (SELECT n_tup_hot_upd FROM pg_stat_user_tables WHERE schemaname = 'bifrost_server' AND relname = 'workflow_run'),
                           (SELECT n_tup_ins FROM pg_stat_user_tables WHERE schemaname = 'bifrost_allocation' AND relname = 'intent')
                    """);
                await using var reader = await command.ExecuteReaderAsync(this.Token);
                await reader.ReadAsync(this.Token);
                var stats = new TableStats(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3));
                if (stats.Updates >= minimumUpdates && stats == previous)
                {
                    return stats;
                }

                previous = stats;
                await Task.Delay(400, this.Token);
            }
        }

        /// <summary>Reads the write counters of every table, as text, so that a failed WAL gate names the tables that wrote.</summary>
        public async Task<Dictionary<string, long>> ReadWritesAsync()
        {
            await using var command = this.Observer.CreateCommand(
                "SELECT schemaname || '.' || relname, n_tup_ins + n_tup_upd + n_tup_del FROM pg_stat_user_tables");
            await using var reader = await command.ExecuteReaderAsync(this.Token);
            var writes = new Dictionary<string, long>(StringComparer.Ordinal);
            while (await reader.ReadAsync(this.Token))
            {
                writes[reader.GetString(0)] = reader.GetInt64(1);
            }

            return writes;
        }

        /// <summary>Returns when two reads of the exchange count, 300 ms apart, are the same: the host has finished what the last run left.</summary>
        public async Task WaitForQuietAsync()
        {
            long previous = -1;
            while (this.Exchanges.Exchanges != previous)
            {
                previous = this.Exchanges.Exchanges;
                await Task.Delay(300, this.Token);
            }
        }

        public async Task<long> CountAsync(string sql)
        {
            await using var command = this.Observer.CreateCommand(sql);
            command.Parameters.AddWithValue(this.Tenant);
            return (long)(await command.ExecuteScalarAsync(this.Token))!;
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await this.scope.DisposeAsync();
                await this.host.StopAsync(CancellationToken.None);
            }
            finally
            {
                this.host.Dispose();
                await this.Exchanges.DisposeAsync();
                await this.Operations.DisposeAsync();
                await this.Observer.DisposeAsync();
                await this.database.DisposeAsync();
                this.timeout.Dispose();
            }
        }
    }
}
