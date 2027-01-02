// =============================================================================
// <copyright file="WorkflowKernelLaneProtocolTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Data;
using System.Reflection;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// PostgreSQL tests of the kernel lanes (slot, step and cross-pool) on the installed workflow store: side records
/// commit with the outcome of their item, a held run is busy for its own item only, a cross-pool step is one
/// exchange, the depth test takes no lane lock, and pool places are conserved. Each case uses a private database. A
/// case that cannot reach PostgreSQL fails: it does not skip.
/// </summary>
/// <remarks>
/// Each case uses a private database cloned from a pre-migrated template database and drops it at its end. Cases
/// inside this class stay serialized on a class-scoped key so they never contend with each other on template cloning
/// or starve sibling tests in the assembly.
/// </remarks>
[NotInParallel(nameof(WorkflowKernelLaneProtocolTests))]
[Bifrost.Conventions.LockWaitTimingControl]
public sealed class WorkflowKernelLaneProtocolTests
{
    private const string Tenant = "t";
    private const string Workflow = "flow";

    /// <summary>
    /// Helpers in a schema of the test. <c>kt.u</c> makes a fixed id. <c>kt.start</c> starts run <c>flow@1</c> of tenant
    /// <c>t</c> in pool <c>p1</c> with run id <c>u(n)</c>, invocation <c>u(n+1)</c>, work <c>u(n+2)</c> and lease
    /// <c>u(n+3)</c>.
    /// </summary>
    private const string Fixture = """
        CREATE SCHEMA kt;
        INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy)
        VALUES ('p1', 100, 100, 'fifo:1'), ('p2', 100, 100, 'fifo:1');

        CREATE FUNCTION kt.u(n integer) RETURNS uuid LANGUAGE sql IMMUTABLE AS
        $$ SELECT ('00000000-0000-0000-0000-' || lpad(n::text, 12, '0'))::uuid $$;

        CREATE FUNCTION kt.start(p_scope text, p_n integer) RETURNS text LANGUAGE sql AS $$
            SELECT string_agg(o_kind || ':' || (o_admitted_at IS NOT NULL), ',')
            FROM bifrost_server.advance_leases_v2(
                '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}',
                ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[p_scope], ARRAY[kt.u(p_n)],
                ARRAY['dep'], ARRAY['digest'], ARRAY['Running'], ARRAY['first'], ARRAY['{"s":1}'], ARRAY['{}'],
                ARRAY['op'], ARRAY['effect'], ARRAY['{}'], ARRAY[true],
                ARRAY[kt.u(p_n + 1)], ARRAY[kt.u(p_n + 2)], ARRAY[kt.u(p_n + 3)],
                'p1', 100, 100, 64, 64, interval '1 minute', 1, false, '', NULL, 'fifo:1', true, true) $$;
        """;

    private static readonly WorkflowPendingLimits Pending = new() { Pool = 100, PerTenant = 100 };
    private static readonly AllocationLimits Wide = new() { Pool = 64, PerTenant = 64, FirstInFirstOut = true };

    /// <summary>
    /// A signal that is ready to run is replaced by an immediate sleep while a claim is open. PostgreSQL can follow
    /// the update when it locks the queue row while still reading the earlier revision of the run. That claim must
    /// leave the new visit to the next statement so it cannot lease a sleep that its snapshot cannot serve.
    /// </summary>
    /// <param name="brokenStore">Reuse the old queue sequence to reproduce the stale claim.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AClaimThatStartedBeforeAWaitWasReplacedLeavesTheNewWakeDue(bool brokenStore)
    {
        await using var db = await LaneDatabase.CreateAsync();
        if (brokenStore)
        {
            await db.ReplaceInFunctionAsync("sync_wait_queue_v1", "queued_seq = EXCLUDED.queued_seq,", string.Empty);
        }

        await db.ExecuteAsync("""
            SELECT kt.start('a', 100);
            UPDATE bifrost_server.workflow_run
            SET status = 'Waiting', active_work_id = NULL, lease_id = NULL, lease_expires_at = NULL, current_node = 'await-go'
            WHERE scope = 'a';
            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            VALUES ('p1', 't', 'flow', 1, 'a', kt.u(110), now(), now(), 6);
            """);
        await db.ReplaceInFunctionAsync(
            "claim_due_waits_v2", "SELECT clock_timestamp() AS now", "SELECT clock_timestamp() AS now FROM pg_advisory_xact_lock(1201)");

        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        var ct = timeout.Token;
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));
        await using var writerScope = await WorkflowConnectionScope.OpenAsync(db.Direct, ct);
        var writer = writerScope.Connection;
        await using var tx = await writer.BeginTransactionAsync(ct);
        await using (var hold = new NpgsqlCommand("SELECT pg_advisory_xact_lock(1201)", writer, tx))
        {
            await hold.ExecuteNonQueryAsync(ct);
        }

        var claim = kernel.ClaimDueWaitsWithHorizonAsync("p1", 1, [], [], ct);
        while (!claim.IsCompleted && !await db.IsBlockingAsync(writer.ProcessID, ct))
        {
            await Task.Delay(10, ct);
        }

        await Assert.That(claim.IsCompleted).IsFalse().Because("the claim must have its statement snapshot before the visit changes");
        await using (var replace = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run SET revision = 2, current_node = 'nap' WHERE scope = 'a';
            SELECT bifrost_server.open_visit_v1(
                '', 't', 'flow', 1, 'a', 1, 2, 'nap', 'p1', 2::smallint, kt.u(111), now(), NULL, NULL, NULL, NULL, NULL, now());
            SELECT bifrost_server.sync_wait_queue_v1(kt.u(100), 't', 'flow', 1, 'a', 1, 2, now());
            """,
            writer,
            tx))
        {
            await replace.ExecuteNonQueryAsync(ct);
        }

        await FencedCommit.CommitOnceAsync(tx, ct);
        var earlier = (await claim).Items;
        var next = (await kernel.ClaimDueWaitsWithHorizonAsync("p1", 1, [], [], ct)).Items;
        if (brokenStore)
        {
            await Assert.That(earlier.Count).IsEqualTo(1);
            await Assert.That(earlier[0].CursorId).IsEqualTo(U(111));
            await Assert.That(earlier[0].Revision).IsEqualTo(1);
            await Assert.That(earlier[0].CurrentNode).IsEqualTo("await-go");
            await Assert.That(next.Count).IsEqualTo(0).Because("the stale claim leased the new visit");
            return;
        }

        await Assert.That(earlier.Count).IsEqualTo(0).Because("the old snapshot cannot evaluate the replacement timer");
        await Assert.That(next.Count).IsEqualTo(1).Because("the new timer is due without waiting for the old claim to expire");
        await Assert.That(next[0].CursorId).IsEqualTo(U(111));
        await Assert.That(next[0].Revision).IsEqualTo(2);
        await Assert.That(next[0].CurrentNode).IsEqualTo("nap");
    }

    /// <summary>Returning starts can join a terminal commit even if the start queue was empty at the flush boundary.</summary>
    [Test]
    public async Task ReturningStartsWakeTheBatchAndAnEarlierWakeCannotReleaseItsSuccessor()
    {
        var clock = new Microsoft.Extensions.Time.Testing.FakeTimeProvider();
        var first = new WorkflowKernel<LanePayload, LaneSnapshot>.StartBatchWait(16);
        var fill = first.WaitAsync(clock).AsTask();
        first.Observe(0, 16, recovery: false);
        first.Observe(15, 16, recovery: false);
        await Assert.That(fill.IsCompleted).IsFalse();
        first.Observe(16, 16, recovery: false);
        await fill.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(10)));

        var next = new WorkflowKernel<LanePayload, LaneSnapshot>.StartBatchWait(16);
        var deadline = next.WaitAsync(clock).AsTask();
        first.Observe(16, 16, recovery: true);
        clock.Advance(TimeSpan.FromMicroseconds(900));
        await Assert.That(deadline.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromMicroseconds(100));
        await deadline.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(10)));
    }

    /// <summary>Only a late loaded commit can extend the next wait. Completion and a recovery round clear the hint.</summary>
    [Test]
    public async Task HandoffWaitAdaptsOnlyAfterALateLoadedSlotCommit()
    {
        var clock = new Microsoft.Extensions.Time.Testing.FakeTimeProvider();
        var limit = TestTiming.Deadline(TimeSpan.FromSeconds(10));
        var first = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var ordinary = WorkflowKernel<LanePayload, LaneSnapshot>.WaitForHandoffSlotAsync(first, 12, false, clock).AsTask();
        clock.Advance(TimeSpan.FromMilliseconds(11));
        await Assert.That(ordinary.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromMilliseconds(1));
        bool late = await ordinary.WaitAsync(limit);
        await Assert.That(late).IsTrue();
        await Assert.That(first.Task.IsCompleted).IsFalse();

        var second = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var joined = WorkflowKernel<LanePayload, LaneSnapshot>.WaitForHandoffSlotAsync(second, 12, late, clock).AsTask();
        first.SetResult(true);
        clock.Advance(TimeSpan.FromMilliseconds(13));
        await Assert.That(joined.IsCompleted).IsFalse();
        second.SetResult(true);
        await Assert.That(await joined.WaitAsync(limit)).IsFalse();

        var pending = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var capped = WorkflowKernel<LanePayload, LaneSnapshot>.WaitForHandoffSlotAsync(pending, 12, late, clock).AsTask();
        clock.Advance(TimeSpan.FromMilliseconds(23));
        await Assert.That(capped.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromMilliseconds(1));
        await Assert.That(await capped.WaitAsync(limit)).IsTrue();

        int shortCap = WorkflowKernel.LaneRoundCapMilliseconds;
        var urgent = WorkflowKernel<LanePayload, LaneSnapshot>.WaitForHandoffSlotAsync(pending, shortCap, late, clock).AsTask();
        clock.Advance(TimeSpan.FromMilliseconds(shortCap));
        await Assert.That(await urgent.WaitAsync(limit)).IsFalse();
        await Assert.That(pending.Task.IsCompleted).IsFalse();
    }

    /// <summary>Do not hold recovered work or a full batch behind new arrivals. A wake before awaiting is retained.</summary>
    /// <param name="terminals">The number of ordinary completions waiting.</param>
    /// <param name="recovery">Whether a recovered attempt is waiting.</param>
    [Test]
    [Arguments(1, true)]
    [Arguments(128, false)]
    public async Task RecoveryOrFullTerminalBatchWakesTheSlotWriterImmediately(int terminals, bool recovery)
    {
        var wait = new WorkflowKernel<LanePayload, LaneSnapshot>.StartBatchWait(16);
        wait.Observe(0, terminals, recovery);
        var ready = wait.WaitAsync(new Microsoft.Extensions.Time.Testing.FakeTimeProvider());
        await Assert.That(ready.IsCompletedSuccessfully).IsTrue();
        await ready;
    }

    /// <summary>
    /// The depth test of lane pacing returns while another thread holds the lock of each of the four lanes. The earlier
    /// form took three of those locks, so it waited here. Detects: a lane that holds its lock delays the pacing of the
    /// other lanes.
    /// </summary>
    [Test]
    public async Task DepthTestReadsOneCounterAndTakesNoLaneLock()
    {
        await using var unused = BifrostNpgsqlDataSourceDefaults.CreatePooled("Host=127.0.0.1;Port=1");
        var kernel = new LaneKernel(unused, "p1", Wide, new LanePool(8, releaseTwice: false));
        string[] gates = ["workflowPoolSlotGate", "fusedHandoffGate", "continuationGate", "crossPoolGate"];
        var locks = new List<Lock>();
        foreach (string gate in gates)
        {
            FieldInfo? field = typeof(WorkflowKernel<LanePayload, LaneSnapshot>).GetField(gate, BindingFlags.Instance | BindingFlags.NonPublic);
            await Assert.That(field).IsNotNull();
            locks.Add((Lock)field!.GetValue(kernel)!);
        }

        var waitLimit = TestTiming.Deadline(TimeSpan.FromSeconds(30));
        using var held = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var holder = new Thread(() =>
        {
            foreach (Lock gate in locks)
            {
                gate.Enter();
            }

            try
            {
                held.Set();
                _ = release.Wait(waitLimit);
            }
            finally
            {
                foreach (Lock gate in locks)
                {
                    gate.Exit();
                }
            }
        });
        holder.Start();
        try
        {
            await Assert.That(held.Wait(waitLimit)).IsTrue();
            bool below = await Task.Run(() => kernel.IsActiveAndQueuedBelowRoundMinimum()).WaitAsync(waitLimit);
            await Assert.That(below).IsTrue();
            await Assert.That(kernel.QueuedLaneDepth).IsEqualTo(0);
        }
        finally
        {
            release.Set();
            _ = holder.Join(waitLimit);
        }
    }

    /// <summary>
    /// Thirty-two fork arms finish in one slot-lane flush, each with its settlement as a side record. The flush is one
    /// exchange. The barrier counts the batch one time and reaches zero, each arm has one outcome row, and the parent
    /// gets one inline claim or one remote run-ready row. The broken control counts the batch as one arm. Its barrier
    /// stays at 31 and the parent is never woken, so the same checks fail. Detects: arms that settle together are
    /// counted one by one against one snapshot, and the parent never joins (defect B-2 for forks).
    /// </summary>
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    public async Task ThirtyTwoArmsThatSettleInOneFlushJoinOnce(bool brokenStore, bool remoteParent)
    {
        await using var db = await LaneDatabase.CreateAsync();
        if (brokenStore)
        {
            await db.ReplaceInFunctionAsync(
                "kernel_side_records_v1",
                "greatest(0, b.remaining_arms - c.settled)",
                "greatest(0, b.remaining_arms - 1)");
        }

        await db.ExecuteAsync("SELECT kt.start('p', 100); SELECT kt.start('x', 500)");
        await Assert.That(await db.TextAsync("""
            SELECT o_code || ':' || o_revision || ':' || o_started
            FROM (SELECT array_agg(i ORDER BY i) AS idx FROM generate_series(0, 31) AS i) AS arms,
            LATERAL bifrost_server.start_children_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['p'],
                ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(102)], ARRAY[kt.u(103)], ARRAY[8::smallint], ARRAY[kt.u(110)],
                ARRAY['fork'], ARRAY['{"s":2}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'], ARRAY['join'],
                ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::uuid], NULL, NULL,
                array_fill(0, ARRAY[32]), array_fill(NULL::uuid, ARRAY[32]), arms.idx, array_fill(NULL::text, ARRAY[32]), array_fill('flow'::text, ARRAY[32]),
                array_fill(1, ARRAY[32]), ARRAY(SELECT 'p/' || lpad(i::text, 2, '0') FROM unnest(arms.idx) AS i),
                ARRAY(SELECT kt.u(1000 + i) FROM unnest(arms.idx) AS i), array_fill('dep'::text, ARRAY[32]),
                array_fill('digest'::text, ARRAY[32]), array_fill(0::smallint, ARRAY[32]), array_fill('arm'::text, ARRAY[32]),
                array_fill('e'::text, ARRAY[32]), ARRAY(SELECT '{"arm":' || i || '}' FROM unnest(arms.idx) AS i),
                array_fill(''::text, ARRAY[32]), array_fill(''::text, ARRAY[32]),
                ARRAY(SELECT kt.u(2000 + i) FROM unnest(arms.idx) AS i), array_fill('p1'::text, ARRAY[32]), array_fill(''::text, ARRAY[32]),
                array_fill(''::text, ARRAY[32]), NULL)
            """)).IsEqualTo("1:2:32");
        if (remoteParent)
        {
            await db.ExecuteAsync("UPDATE bifrost_server.workflow_join_barrier SET pool = 'p2'");
        }

        await Assert.That(await db.TextAsync(
            "SELECT count(*)::text FROM bifrost_server.claim_queued_leases_v2('p1', 100, 100, 64, 64, interval '1 minute', 64, 'fifo:1', false, '')"))
            .IsEqualTo("32");

        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));
        var arms = await db.ReadLeasedRunsAsync("p/%");
        await Assert.That(arms.Count).IsEqualTo(32);
        Guid barrier = U(110);

        kernel.CloseGate();
        Task<bool> primer = kernel.FinishAsync(new LeasedRun("x", 1, 1, U(502), U(503)), sideRecords: null);
        await kernel.WaitForFlushAtGateAsync();
        var finishes = new List<Task<bool>>();
        for (int i = 0; i < arms.Count; i++)
        {
            int armIndex = int.Parse(arms[i].Scope.AsSpan(2), System.Globalization.CultureInfo.InvariantCulture);
            finishes.Add(kernel.FinishAsync(arms[i], [WorkflowKernel.KernelSideRecord.ArmSettled(WorkflowKernel.VisitId.From(barrier), armIndex, WorkflowKernel.RunEnd.Completed)]));
        }

        await Assert.That(kernel.QueuedLaneDepth).IsEqualTo(32);
        await Assert.That(kernel.IsActiveAndQueuedBelowRoundMinimum()).IsFalse();
        int flushesBefore = kernel.FlushCount;
        int exchangesBefore = db.Exchanges;
        kernel.OpenGate();
        await Assert.That(await primer).IsTrue();
        bool[] applied = await Task.WhenAll(finishes);

        await Assert.That(applied.All(static value => value)).IsTrue();
        await Assert.That(kernel.FlushCount - flushesBefore).IsEqualTo(2);
        await Assert.That(db.Exchanges - exchangesBefore).IsEqualTo(2);
        await Assert.That(kernel.QueuedLaneDepth).IsEqualTo(0);
        string settled = await db.TextAsync("""
            SELECT (SELECT remaining_arms || '/' || joined FROM bifrost_server.workflow_join_barrier)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_arm_outcome)
                || ' ' || COALESCE((SELECT string_agg(scope || '=' || queue_kind, ',') FROM bifrost_server.workflow_queue), 'none')
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_run WHERE scope LIKE 'p/%' AND status = 'Completed')
            """);
        if (brokenStore || remoteParent)
        {
            await Assert.That(settled).IsEqualTo(brokenStore ? "31/false 32 none 32" : "0/false 32 p=6 32");
            await Assert.That(kernel.InlineJoins).IsEmpty();
            await Assert.That(await db.TextAsync(
                "SELECT count(*)::text FROM bifrost_server.workflow_join_barrier WHERE inline_claim_until IS NOT NULL")).IsEqualTo("0");
            return;
        }

        await Assert.That(settled).IsEqualTo("0/false 32 none 32");
        await Assert.That(kernel.InlineJoins.Count).IsEqualTo(1);
        var claim = kernel.InlineJoins.Single();
        await Assert.That(claim.Parent.Scope).IsEqualTo("p");
        await Assert.That(claim.Barrier).IsEqualTo(barrier);
        await Assert.That(claim.Revision).IsEqualTo(2);
        await Assert.That(await db.TextAsync(
            "SELECT count(*)::text FROM bifrost_server.workflow_join_barrier WHERE inline_claim_until > clock_timestamp()")).IsEqualTo("1");
    }

    /// <summary>
    /// Two compensable jobs of two fork arms hand off in one step-lane flush: the flush is one exchange and each arm keeps
    /// one ledger entry on its own run. A child then finishes with its settlement: one exchange writes the terminal
    /// state, the outcome on the link and the run-ready row of the parent. A finish with a lease that is not the current
    /// one writes no settlement. Detects: the outcome commits and a second transaction informs the parent (B-2), and a
    /// ledger entry is written without the lease check of its job (B-10).
    /// </summary>
    [Test]
    public async Task ChildSettlementAndLedgerEntryCommitWithTheOutcome()
    {
        await using var db = await LaneDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('a', 100); SELECT kt.start('b', 200); SELECT kt.start('p', 300); SELECT kt.start('x', 500)");
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));
        Guid fork = U(900);

        kernel.CloseGate();
        Task<AllocatedWorkGrant?> primer = kernel.HandOffAsync(new LeasedRun("x", 1, 1, U(502), U(503)), sideRecords: null);
        await kernel.WaitForFlushAtGateAsync();
        Task<AllocatedWorkGrant?> first = kernel.HandOffAsync(
            new LeasedRun("a", 1, 1, U(102), U(103)),
            [WorkflowKernel.KernelSideRecord.LedgerEntry(WorkflowKernel.InvocationId.From(U(101)), WorkflowKernel.WorkId.From(U(102)), "first", "effect-a", fork: fork, armIndex: 0)]);
        Task<AllocatedWorkGrant?> second = kernel.HandOffAsync(
            new LeasedRun("b", 1, 1, U(202), U(203)),
            [WorkflowKernel.KernelSideRecord.LedgerEntry(WorkflowKernel.InvocationId.From(U(201)), WorkflowKernel.WorkId.From(U(202)), "first", "effect-b", fork: fork, armIndex: 1)]);
        int exchangesBefore = db.Exchanges;
        kernel.OpenGate();
        await Assert.That(await primer).IsNotNull();
        await Assert.That(await first).IsNotNull();
        await Assert.That(await second).IsNotNull();
        await Assert.That(db.Exchanges - exchangesBefore).IsEqualTo(2);
        await Assert.That(await db.TextAsync("""
            SELECT string_agg(r.scope || '/' || l.step_ord || '/' || l.node_key || '/' || l.effect_id || '/' || l.outcome_revision
                              || '/' || l.arm_index || '/' || (l.fork_id = kt.u(900)), ',' ORDER BY r.scope)
            FROM bifrost_server.workflow_compensation_ledger AS l
            JOIN bifrost_server.workflow_run AS r ON r.run_id = l.run_id
            """)).IsEqualTo("a/1/first/effect-a/2/0/true,b/1/first/effect-b/2/1/true");

        await Assert.That(await db.TextAsync("""
            SELECT o_code || ':' || o_started FROM bifrost_server.start_children_batch_v1('', ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['p'],
                ARRAY[1]::bigint[], ARRAY[1], ARRAY[kt.u(302)], ARRAY[kt.u(303)], ARRAY[7::smallint], ARRAY[kt.u(320)],
                ARRAY['call'], ARRAY['{"s":3}'], ARRAY['{}'], ARRAY[''], ARRAY['p1'], ARRAY[NULL::text],
                ARRAY[NULL::uuid], ARRAY[NULL::text], ARRAY[NULL::uuid], NULL, NULL,
                ARRAY[0], ARRAY[kt.u(320)], ARRAY[0], ARRAY[NULL::text], ARRAY['flow'], ARRAY[1], ARRAY['p/child'], ARRAY[kt.u(330)],
                ARRAY['dep'], ARRAY['digest'], ARRAY[0::smallint], ARRAY['first'], ARRAY['e'], ARRAY['{"c":1}'], ARRAY[''], ARRAY[''],
                ARRAY[kt.u(331)], ARRAY['p1'], ARRAY[''], ARRAY[''], NULL)
            """)).IsEqualTo("1:1");
        await Assert.That(await db.TextAsync(
            "SELECT count(*)::text FROM bifrost_server.claim_queued_leases_v2('p1', 100, 100, 64, 64, interval '1 minute', 8, 'fifo:1', false, '')"))
            .IsEqualTo("1");
        LeasedRun child = (await db.ReadLeasedRunsAsync("p/child")).Single();

        bool stale = await kernel.FinishAsync(child with { LeaseId = U(999) }, [WorkflowKernel.KernelSideRecord.ChildSettled(WorkflowKernel.ChildCallId.From(U(320)), WorkflowKernel.RunEnd.Completed)]);
        await Assert.That(stale).IsFalse();
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT COALESCE(terminal_outcome, 'open') FROM bifrost_server.workflow_child_link)
                || ' ' || (SELECT status FROM bifrost_server.workflow_run WHERE scope = 'p/child')
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_queue)
            """)).IsEqualTo("open Running 0");

        exchangesBefore = db.Exchanges;
        bool finished = await kernel.FinishAsync(child, [WorkflowKernel.KernelSideRecord.ChildSettled(WorkflowKernel.ChildCallId.From(U(320)), WorkflowKernel.RunEnd.Completed)]);
        await Assert.That(finished).IsTrue();
        await Assert.That(db.Exchanges - exchangesBefore).IsEqualTo(1);
        await Assert.That(await db.TextAsync("""
            SELECT (SELECT terminal_outcome || '/' || final_revision FROM bifrost_server.workflow_child_link)
                || ' ' || (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'p/child')
                || ' ' || (SELECT string_agg(scope || '=' || queue_kind, ',') FROM bifrost_server.workflow_queue)
            """)).IsEqualTo("Completed/2 Completed/2 p=6");
        await Assert.That(kernel.QueuedLaneDepth).IsEqualTo(0);
    }

    /// <summary>A failed connection return must never retry the return or obscure the first error.</summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AFailedReturnReleasesTheLaneConnectionOnce(bool failCarrierRetry)
    {
        await using var db = await LaneDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('a', 100)");
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false))
        {
            FailConnectionReturn = true,
        };
        if (failCarrierRetry)
        {
            await db.ExecuteAsync("ALTER FUNCTION bifrost_server.finish_carriers_v2 RENAME TO missing_carrier_retry");
        }

        var run = new LeasedRun("a", 1, 1, U(102), U(failCarrierRetry ? 999 : 103));
        var error = await Assert.ThrowsAsync<IOException>(() => failCarrierRetry
            ? (Task)kernel.FinishAsync(run, sideRecords: null)
            : kernel.CrossPoolAsync(run, "p2", reserved: true));

        await Assert.That(kernel.ReturnCount).IsEqualTo(1);
        await Assert.That(kernel.ReturnedFaulted).IsEqualTo(failCarrierRetry);
        await Assert.That(error!.Message).IsEqualTo("Return 1 failed.");
    }

    /// <summary>
    /// Two steps whose successors run in pool <c>p2</c> go to the store as one exchange. The step with a reserved place
    /// gets the lease of <c>p2</c> in that commit. The other gets a queue row there. Both free their place in
    /// <c>p1</c>. A step with a lease that is not the current one is not applied and writes nothing. Detects: a
    /// cross-pool step that needs a lock statement, a transaction and three exchanges.
    /// </summary>
    [Test]
    public async Task CrossPoolStepTakesOneExchange()
    {
        await using var db = await LaneDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('a', 100); SELECT kt.start('b', 200); SELECT kt.start('c', 300); SELECT kt.start('x', 500)");
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));

        int exchangesBefore = db.Exchanges;
        var single = await kernel.CrossPoolAsync(new LeasedRun("x", 1, 1, U(502), U(503)), "p2", reserved: true);
        await Assert.That(db.Exchanges - exchangesBefore).IsEqualTo(1);
        await Assert.That(Describe(single)).IsEqualTo("admitted");

        kernel.CloseGate();
        var stale = kernel.CrossPoolAsync(new LeasedRun("c", 1, 1, U(302), U(999)), "p2", reserved: true);
        await kernel.WaitForFlushAtGateAsync();
        var admitted = kernel.CrossPoolAsync(new LeasedRun("a", 1, 1, U(102), U(103)), "p2", reserved: true);
        var queued = kernel.CrossPoolAsync(new LeasedRun("b", 1, 1, U(202), U(203)), "p2", reserved: false);
        exchangesBefore = db.Exchanges;
        kernel.OpenGate();
        await Assert.That(Describe(await stale)).IsEqualTo("not applied");
        await Assert.That(Describe(await admitted)).IsEqualTo("admitted");
        await Assert.That(Describe(await queued)).IsEqualTo("queued");
        await Assert.That(db.Exchanges - exchangesBefore).IsEqualTo(2);

        await Assert.That(await db.TextAsync("""
            SELECT (SELECT string_agg(pool || '=' || active_count, ',' ORDER BY pool) FROM bifrost_allocation.pool)
                || ' ' || (SELECT string_agg(scope || '@' || pool, ',' ORDER BY scope) FROM bifrost_server.workflow_slot)
                || ' ' || (SELECT string_agg(scope || '@' || pool || '/' || queue_kind, ',') FROM bifrost_server.workflow_queue)
                || ' ' || (SELECT string_agg(scope || '=' || revision || '/' || (lease_id IS NOT NULL), ',' ORDER BY scope) FROM bifrost_server.workflow_run)
            """)).IsEqualTo("p1=1,p2=2 a@p2,c@p1,x@p2 b@p2/3 a=2/true,b=2/false,c=1/true,x=2/true");
        await Assert.That(kernel.QueuedLaneDepth).IsEqualTo(0);
    }

    /// <summary>
    /// Another session holds one run. A hand-off, a finish and a cross-pool step of that run are busy: the other item of
    /// each flush commits while the run is held, the busy item is sent again alone, and it is applied after the run is
    /// free. It is never reported as not applied. The broken control uses a store copy of the hand-off that waits for
    /// the lock: the flush then blocks behind the holder and the other item does not commit. Detects: one held run
    /// stops a shared lane, and a busy outcome is lost or becomes a failed step.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task HeldRunIsBusyForItsItemOnlyAndIsAppliedAfterTheRelease(bool brokenStore)
    {
        await using var db = await LaneDatabase.CreateAsync();
        if (brokenStore)
        {
            await db.ReplaceInFunctionAsync("hand_off_lease_v2", "FOR NO KEY UPDATE SKIP LOCKED", "FOR NO KEY UPDATE");
        }

        await db.ExecuteAsync("SELECT kt.start('a', 100); SELECT kt.start('b', 200)");
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));

        await using var holderScope = await WorkflowConnectionScope.OpenAsync(db.Direct, timeout.Token);
        var holder = holderScope.Connection;

        async Task<NpgsqlTransaction> HoldRunAsync()
        {
            var held = await holder.BeginTransactionAsync(timeout.Token);
            await using var hold = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'a' FOR UPDATE", holder, held);
            await hold.ExecuteNonQueryAsync(timeout.Token);
            return held;
        }

        Task<AllocatedWorkGrant?> heldHandOff;
        AllocatedWorkGrant? freeNext;
        await using (var held = await HoldRunAsync())
        {
            heldHandOff = kernel.HandOffAsync(new LeasedRun("a", 1, 1, U(102), U(103)), sideRecords: null);
            Task<AllocatedWorkGrant?> freeHandOff = kernel.HandOffAsync(new LeasedRun("b", 1, 1, U(202), U(203)), sideRecords: null);
            bool blocked = false;
            while (!freeHandOff.IsCompleted && !blocked)
            {
                blocked = await db.IsBlockingAsync(holder.ProcessID, timeout.Token);
                if (blocked)
                {
                    continue;
                }

                await Task.Delay(10, timeout.Token);
            }

            if (brokenStore)
            {
                await Assert.That(blocked).IsTrue();
                await Assert.That(freeHandOff.IsCompleted).IsFalse();
                await FencedCommit.CommitOnceAsync(held, timeout.Token);
                await Assert.That(await heldHandOff.WaitAsync(timeout.Token)).IsNotNull();
                await Assert.That(await freeHandOff.WaitAsync(timeout.Token)).IsNotNull();
                await Assert.That(kernel.BusyRetryCount).IsEqualTo(0L);
                return;
            }

            await Assert.That(blocked).IsFalse();
            freeNext = await freeHandOff;
            await Assert.That(freeNext).IsNotNull();
            await kernel.WaitForBusyRetriesAsync(1, timeout.Token);
            await Assert.That(heldHandOff.IsCompleted).IsFalse();

            bool freeFinished = await kernel.FinishAsync(new LeasedRun("b", 1, 2, U(202), freeNext!.Lease!.LeaseId), sideRecords: null)
                .WaitAsync(timeout.Token);
            await Assert.That(freeFinished).IsTrue();
            await Assert.That(await db.TextAsync(
                "SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
                .IsEqualTo("a=Running/1,b=Completed/3");
            await FencedCommit.CommitOnceAsync(held, timeout.Token);
        }

        AllocatedWorkGrant? heldNext = await heldHandOff.WaitAsync(timeout.Token);
        await Assert.That(heldNext).IsNotNull();

        AllocatedWorkGrant inSecondPool;
        await using (var held = await HoldRunAsync())
        {
            long retries = kernel.BusyRetryCount;
            var heldCrossPool = kernel.CrossPoolAsync(new LeasedRun("a", 1, 2, U(102), heldNext!.Lease!.LeaseId), "p2", reserved: true);
            await kernel.WaitForBusyRetriesAsync(retries + 1, timeout.Token);
            await Assert.That(heldCrossPool.IsCompleted).IsFalse();
            await FencedCommit.CommitOnceAsync(held, timeout.Token);
            var crossed = await heldCrossPool.WaitAsync(timeout.Token);
            await Assert.That(Describe(crossed)).IsEqualTo("admitted");
            inSecondPool = crossed.Match<AllocatedWorkGrant?>(static next => next.NextGrant, static () => null, static _ => null, static _ => null, static () => null)!;
        }

        var second = new LaneKernel(db.Lanes, "p2", Wide, new LanePool(8, releaseTwice: false));
        await using (var held = await HoldRunAsync())
        {
            Task<bool> heldFinish = second.FinishAsync(
                new LeasedRun("a", 1, 3, inSecondPool.WorkId, inSecondPool.Lease!.LeaseId),
                sideRecords: null);
            await second.WaitForBusyRetriesAsync(1, timeout.Token);
            await Assert.That(heldFinish.IsCompleted).IsFalse();
            await FencedCommit.CommitOnceAsync(held, timeout.Token);
            await Assert.That(await heldFinish.WaitAsync(timeout.Token)).IsTrue();
        }

        await Assert.That(await db.TextAsync("""
            SELECT (SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run)
                || ' ' || (SELECT string_agg(pool || '=' || active_count, ',' ORDER BY pool) FROM bifrost_allocation.pool)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_slot)
            """)).IsEqualTo("a=Completed/4,b=Completed/3 p1=0,p2=0 0");
        await Assert.That(kernel.QueuedLaneDepth).IsEqualTo(0);
        await Assert.That(second.QueuedLaneDepth).IsEqualTo(0);
    }

    /// <summary>
    /// The continuation lane, the fourth lane. Another session holds the run of tenant <c>t</c>. The continuation of a
    /// run of tenant <c>u</c> in the same flush commits while the run is held, the held item is busy and is sent again
    /// alone, and it is applied after the release: its waiter gets true, so the busy outcome is not lost. The broken
    /// control is the lane in wait mode: the flush then blocks behind the holder (seen through <c>pg_blocking_pids</c>)
    /// and the run of the other tenant does not commit. Detects: one held run delays another tenant in the continuation
    /// lane, and a busy continuation is lost or is reported as stale.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task HeldRunIsBusyInTheContinuationLaneAndDelaysNoOtherTenant(bool brokenLane)
    {
        await using var db = await LaneDatabase.CreateAsync();
        await db.ExecuteAsync("""
            SELECT kt.start('a', 100);
            SELECT kt.start('b', 200);
            UPDATE bifrost_server.workflow_run SET tenant = 'u' WHERE scope = 'b';
            UPDATE bifrost_server.workflow_slot SET tenant = 'u' WHERE work_id = kt.u(202);
            """);
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false)) { WaitForHeldRuns = brokenLane };
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        LeasedRun held = (await db.ReadLeasedRunsAsync("a")).Single();
        LeasedRun free = (await db.ReadLeasedRunsAsync("b")).Single();

        await using var holderScope = await WorkflowConnectionScope.OpenAsync(db.Direct, timeout.Token);
        var holder = holderScope.Connection;
        await using var hold = await holder.BeginTransactionAsync(timeout.Token);
        await using (var lockRun = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'a' FOR UPDATE", holder, hold))
        {
            await lockRun.ExecuteNonQueryAsync(timeout.Token);
        }

        Task<bool> heldCommit = kernel.ContinueAsync("t", held);
        Task<bool> freeCommit = kernel.ContinueAsync("u", free);
        bool blocked = false;
        while (!freeCommit.IsCompleted && !blocked)
        {
            blocked = await db.IsBlockingAsync(holder.ProcessID, timeout.Token);
            if (!blocked)
            {
                await Task.Delay(10, timeout.Token);
            }
        }

        if (brokenLane)
        {
            await Assert.That(blocked).IsTrue();
            await Assert.That(freeCommit.IsCompleted).IsFalse();
            await FencedCommit.CommitOnceAsync(hold, timeout.Token);
            await Assert.That(await heldCommit.WaitAsync(timeout.Token)).IsTrue();
            await Assert.That(await freeCommit.WaitAsync(timeout.Token)).IsTrue();
            await Assert.That(kernel.BusyRetryCount).IsEqualTo(0L);
            return;
        }

        await Assert.That(blocked).IsFalse();
        await Assert.That(await freeCommit.WaitAsync(timeout.Token)).IsTrue();
        await kernel.WaitForBusyRetriesAsync(1, timeout.Token);
        await Assert.That(heldCommit.IsCompleted).IsFalse();
        await Assert.That(await db.TextAsync(
            "SELECT string_agg(tenant || '/' || scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
            .IsEqualTo("t/a=Running/1,u/b=Completed/2");
        await FencedCommit.CommitOnceAsync(hold, timeout.Token);

        await Assert.That(await heldCommit.WaitAsync(timeout.Token)).IsTrue();
        await Assert.That(await db.TextAsync(
            "SELECT string_agg(tenant || '/' || scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
            .IsEqualTo("t/a=Completed/2,u/b=Completed/2");
        await kernel.WaitForIdleLanesAsync(timeout.Token);
    }

    /// <summary>
    /// A lease renewal commits while the continuation lane waits for the run, so the lock takes a version of the row that
    /// the statement does not see. The claim still matches, so the item is busy, is sent again and is applied. Detects: the
    /// lane reports a valid continuation as stale because its run moved.
    /// </summary>
    [Test]
    public async Task ARunThatARenewalMovesDuringTheContinuationIsSentAgainAndNotStale()
    {
        await using var db = await LaneDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('a', 100)");
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false)) { WaitForHeldRuns = true };
        LeasedRun run = (await db.ReadLeasedRunsAsync("a")).Single();

        bool applied = await db.RunBehindRenewalAsync(() => kernel.ContinueAsync("t", run, claimed: false));

        await Assert.That(applied).IsTrue();
        await Assert.That(kernel.BusyRetryCount).IsEqualTo(1L);
        await Assert.That(await db.TextAsync("SELECT status || '/' || revision FROM bifrost_server.workflow_run")).IsEqualTo("Completed/2");
    }

    /// <summary>
    /// A renewal of the same lease commits while the yield or the release waits for the run. The claim is still current, so
    /// the write must find the new version of the run. Detects: an update by the tuple id of the old version changes nothing.
    /// </summary>
    [Test]
    [Arguments(true, "true:true")]
    [Arguments(false, "false:false")]
    public async Task AYieldOrAReleaseFindsTheRunThatARenewalMoved(bool yields, string facts)
    {
        await using var db = await LaneDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('a', 100)");
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));
        LeasedRun run = (await db.ReadLeasedRunsAsync("a")).Single();

        bool result = await db.RunBehindRenewalAsync(() => kernel.EndLeaseEarlyAsync(run, yields));

        await Assert.That(result).IsTrue();
        await Assert.That(await db.TextAsync(
            "SELECT (lease_id IS NULL) || ':' || (lease_expires_at > clock_timestamp()) FROM bifrost_server.workflow_run")).IsEqualTo(facts);
    }

    /// <summary>
    /// The lease expired and the sweeper did not take the run yet, or another owner has it. A yield and a release of the old
    /// claim write nothing (U-10).
    /// </summary>
    [Test]
    [Arguments(true, "lease_expires_at = clock_timestamp() - interval '1 minute'")]
    [Arguments(false, "lease_expires_at = clock_timestamp() - interval '1 minute'")]
    [Arguments(true, "lease_id = kt.u(999)")]
    [Arguments(false, "lease_id = kt.u(999)")]
    public async Task AYieldOrAReleaseOfAnEndedLeaseWritesNothing(bool yields, string change)
    {
        const string Facts = "SELECT concat_ws('|', ctid, lease_id, lease_expires_at) FROM bifrost_server.workflow_run";
        await using var db = await LaneDatabase.CreateAsync();
        await db.ExecuteAsync("SELECT kt.start('a', 100)");
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));
        LeasedRun run = (await db.ReadLeasedRunsAsync("a")).Single();
        await db.ExecuteAsync("UPDATE bifrost_server.workflow_run SET " + change);
        string before = await db.TextAsync(Facts);

        bool result = await kernel.EndLeaseEarlyAsync(run, yields);

        await Assert.That(result).IsEqualTo(!yields);
        await Assert.That(await db.TextAsync(Facts)).IsEqualTo(before);
    }

    /// <summary>
    /// The carrier calls of the step lane and the slot lane. Run <c>a</c> holds a carrier lease (an intent row) and
    /// another session holds its run. A kernel hand-off of run <c>b</c> in the same flush commits while the run is held,
    /// the carrier hand-off is busy and is sent again alone, and it is applied after the release. The same happens for a
    /// carrier finish beside a kernel finish. The broken control is the carrier call in wait mode: the flush then blocks
    /// behind the holder (seen through <c>pg_blocking_pids</c>) and the waiter of run <c>b</c> gets no result. Detects:
    /// one held carrier run delays the other items of a step or slot flush, and a busy carrier outcome is lost.
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task HeldCarrierRunIsBusyInTheStepAndSlotLanesAndDelaysNoOtherItem(bool brokenLane)
    {
        await using var db = await LaneDatabase.CreateAsync();
        await db.ExecuteAsync("""
            SELECT kt.start('a', 100);
            SELECT bifrost_server.materialize_carrier_v2('t', kt.u(101), 1, kt.u(102), kt.u(103));
            SELECT kt.start('b', 200);
            """);
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false)) { WaitForHeldRuns = brokenLane };
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var carried = new LeasedRun("a", 1, 1, U(102), U(103));

        await using var holderScope = await WorkflowConnectionScope.OpenAsync(db.Direct, timeout.Token);
        var holder = holderScope.Connection;

        async Task<NpgsqlTransaction> HoldRunAsync()
        {
            var held = await holder.BeginTransactionAsync(timeout.Token);
            await using var hold = new NpgsqlCommand("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'a' FOR UPDATE", holder, held);
            await hold.ExecuteNonQueryAsync(timeout.Token);
            return held;
        }

        async Task<bool> BlockedOrDoneAsync(Task other)
        {
            bool blocked = false;
            while (!other.IsCompleted && !blocked)
            {
                blocked = await db.IsBlockingAsync(holder.ProcessID, timeout.Token);
                if (!blocked)
                {
                    await Task.Delay(10, timeout.Token);
                }
            }

            return blocked;
        }

        AllocatedWorkGrant? freeNext;
        Task<AllocatedWorkGrant?> heldHandOff;
        await using (var held = await HoldRunAsync())
        {
            heldHandOff = kernel.CarrierHandOffAsync(carried, U(101));
            Task<AllocatedWorkGrant?> freeHandOff = kernel.HandOffAsync(new LeasedRun("b", 1, 1, U(202), U(203)), sideRecords: null);
            bool blocked = await BlockedOrDoneAsync(freeHandOff);
            if (brokenLane)
            {
                await Assert.That(blocked).IsTrue();
                await Assert.That(freeHandOff.IsCompleted).IsFalse();
                await FencedCommit.CommitOnceAsync(held, timeout.Token);
                await Assert.That(await heldHandOff.WaitAsync(timeout.Token)).IsNotNull();
                await Assert.That(await freeHandOff.WaitAsync(timeout.Token)).IsNotNull();
                await Assert.That(kernel.BusyRetryCount).IsEqualTo(0L);
                return;
            }

            await Assert.That(blocked).IsFalse();
            freeNext = await freeHandOff.WaitAsync(timeout.Token);
            await Assert.That(freeNext).IsNotNull();
            await kernel.WaitForBusyRetriesAsync(1, timeout.Token);
            await Assert.That(heldHandOff.IsCompleted).IsFalse();
            await FencedCommit.CommitOnceAsync(held, timeout.Token);
        }

        AllocatedWorkGrant? carriedNext = await heldHandOff.WaitAsync(timeout.Token);
        await Assert.That(carriedNext).IsNotNull();
        await Assert.That(carriedNext!.KernelLease).IsFalse();

        await using (var held = await HoldRunAsync())
        {
            long retries = kernel.BusyRetryCount;
            Task<bool> heldFinish = kernel.CarrierFinishAsync(new LeasedRun("a", 1, 2, U(102), carriedNext.Lease!.LeaseId), U(101));
            Task<bool> freeFinish = kernel.FinishAsync(new LeasedRun("b", 1, 2, U(202), freeNext!.Lease!.LeaseId), sideRecords: null);
            await Assert.That(await BlockedOrDoneAsync(freeFinish)).IsFalse();
            await Assert.That(await freeFinish.WaitAsync(timeout.Token)).IsTrue();
            await kernel.WaitForBusyRetriesAsync(retries + 1, timeout.Token);
            await Assert.That(heldFinish.IsCompleted).IsFalse();
            await FencedCommit.CommitOnceAsync(held, timeout.Token);
            await Assert.That(await heldFinish.WaitAsync(timeout.Token)).IsTrue();
        }

        await Assert.That(await db.TextAsync(
            "SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
            .IsEqualTo("a=Completed/3,b=Completed/3");
        await kernel.WaitForIdleLanesAsync(timeout.Token);
    }

    /// <summary>
    /// Two producers compete for the one place of pool <c>p1</c>, and later for the one place of <c>p2</c>. The run goes
    /// through a cancelled start, a retry that rotates the lease, a park for a delayed retry, a claim of the queued
    /// loser, a cross-pool step to a full pool, a place that passes from a finished run to the queued one, and the last
    /// finish. After each step the active count of the pool, its slot rows, its leased runs and the local place count of
    /// the host are equal, are never above the capacity, and are zero at the end. The broken control releases the local
    /// place twice: the census then fails. Detects: a place that leaks, and a place that two runs spend. The park for a
    /// delayed retry sends its delay as a duration, and the stored due time is exactly the delay after the clock sample
    /// of the function (DR-4); a due time that the host computed from its own clock is not exact, and the check sees it.
    /// </summary>
    [Test]
    public async Task TwoProducersForOnePlaceNeverLeakItOrSpendItTwice()
    {
        await using (var db = await LaneDatabase.CreateAsync())
        {
            await RunPlaceScenarioAsync(db, releaseTwice: false);
        }

        await using (var db = await LaneDatabase.CreateAsync())
        {
            PlaceCensusException? failure = await Assert.ThrowsAsync<PlaceCensusException>(() => RunPlaceScenarioAsync(db, releaseTwice: true));
            await Assert.That(failure!.Message).Contains("After 'park for a delayed retry'");
            await Assert.That(failure.Message).Contains("local places = -1");
        }
    }

    private static async Task RunPlaceScenarioAsync(LaneDatabase db, bool releaseTwice)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        var one = new AllocationLimits { Pool = 1, PerTenant = 1, FirstInFirstOut = true };
        var firstPlaces = new LanePool(1, releaseTwice);
        var secondPlaces = new LanePool(1, releaseTwice);
        var first = new LaneKernel(db.Lanes, "p1", one, firstPlaces) { QueueDeniedStarts = true };
        var second = new LaneKernel(db.Lanes, "p2", one, secondPlaces) { QueueDeniedStarts = true };

        async Task CensusAsync(string step, int expectedFirst, int expectedSecond)
        {
            await db.CensusAsync(step, "p1", firstPlaces, expectedFirst, capacity: 1);
            await db.CensusAsync(step, "p2", secondPlaces, expectedSecond, capacity: 1);
        }

        Task<LaneSnapshot> startA = first.StartAsync("a", CancellationToken.None);
        Task<LaneSnapshot> startB = first.StartAsync("b", CancellationToken.None);
        await Task.WhenAll(startA, startB).WaitAsync(timeout.Token);
        await Task.WhenAny(firstPlaces.WaitForGrantAsync("a", timeout.Token), firstPlaces.WaitForGrantAsync("b", timeout.Token));
        await Assert.That(firstPlaces.Grants.Count).IsEqualTo(1);
        string winner = firstPlaces.Grants.Keys.Single();
        string loser = winner == "a" ? "b" : "a";
        await CensusAsync("two starts compete", 1, 0);

        first.CloseGate();
        Task<LaneSnapshot> primer = first.StartAsync("primer", CancellationToken.None);
        await first.WaitForFlushAtGateAsync();
        using (var cancelled = new CancellationTokenSource())
        {
            Task<LaneSnapshot> cancelledStart = first.StartAsync("cancelled", cancelled.Token);
            await cancelled.CancelAsync();
            first.OpenGate();
            await primer.WaitAsync(timeout.Token);
            await Task.WhenAny(cancelledStart).WaitAsync(timeout.Token);
            await Assert.That(cancelledStart.IsCanceled).IsTrue();
        }

        await first.WaitForIdleLanesAsync(timeout.Token);
        await Assert.That(await db.TextAsync("SELECT count(*)::text FROM bifrost_server.workflow_run WHERE scope = 'cancelled'")).IsEqualTo("0");
        await CensusAsync("cancelled start", 1, 0);

        AllocatedWorkGrant winnerGrant = firstPlaces.Grants[winner];
        var winnerRun = new WorkflowKernel.Run(Workflow, 1, winner, "dep", "digest", 1);
        AllocationLease? rotated = await first.TryRotateKernelLeaseForRetryAsync(winnerGrant, winnerGrant.Lease!, winnerRun, timeout.Token);
        await Assert.That(rotated).IsNotNull();
        await CensusAsync("retry rotates the lease", 1, 0);

        bool parked = await first.TryParkRetryBackoffAsync(
            winnerGrant,
            rotated!,
            winnerRun,
            expectedRevision: 1,
            "p1",
            TimeSpan.FromHours(1),
            timeout.Token);
        await Assert.That(parked).IsTrue();
        await Assert.That(await db.TextAsync($"""
            SELECT (q.not_before - r.updated_at)::text
            FROM bifrost_server.workflow_queue AS q
            JOIN bifrost_server.workflow_run AS r
              ON r.tenant = q.tenant AND r.workflow_name = q.workflow_name
             AND r.workflow_version = q.workflow_version AND r.scope = q.scope
            WHERE q.scope = '{winner}'
            """)).IsEqualTo("01:00:00").Because("the function adds the retry delay to its own clock sample, so the due time carries no host clock");
        firstPlaces.ReleaseHeldPlace();
        await CensusAsync("park for a delayed retry", 0, 0);

        await Assert.That(firstPlaces.TryReserveDirectSlots(1, out _)).IsEqualTo(1);
        List<WorkflowKernel.RecoveredStep> claimed;
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Lanes, timeout.Token))
        {
            var connection = connectionScope.Connection;
            claimed = await first.ClaimQueuedLeasesOnConnectionAsync(connection, "p1", Pending, one, 3, timeout.Token);
        }

        await Assert.That(claimed.Count).IsEqualTo(1);
        await Assert.That(claimed[0].Run.Scope).IsEqualTo(loser);
        await CensusAsync("the queued loser claims the place", 1, 0);
        LeasedRun loserInFirstPool = (await db.ReadLeasedRunsAsync(loser)).Single();

        Task<LaneSnapshot> startC = second.StartAsync("c", CancellationToken.None);
        await startC.WaitAsync(timeout.Token);
        await secondPlaces.WaitForGrantAsync("c", timeout.Token);
        await CensusAsync("a start takes the place of the second pool", 1, 1);

        bool reserved = secondPlaces.TryReserveDirectSlots(1, out _) == 1;
        await Assert.That(reserved).IsFalse();
        var moved = await first.CrossPoolAsync(loserInFirstPool, "p2", reserved, one);
        await Assert.That(Describe(moved)).IsEqualTo("queued");
        firstPlaces.ReleaseHeldPlace();
        second.RecordQueuedWaiterAdded();
        await CensusAsync("cross-pool step to a full pool", 0, 1);

        AllocatedWorkGrant grantC = secondPlaces.Grants["c"];
        bool finishedC = await second.FinishWithGrantAsync(new LeasedRun("c", 1, 1, grantC.WorkId, grantC.Lease!.LeaseId), grantC);
        await Assert.That(finishedC).IsTrue();
        await secondPlaces.WaitForGrantAsync(loser, timeout.Token);
        await CensusAsync("the place passes to the queued run", 0, 1);

        AllocatedWorkGrant loserGrant = secondPlaces.Grants[loser];
        LeasedRun loserInSecondPool = (await db.ReadLeasedRunsAsync(loser)).Single();
        await Assert.That(loserInSecondPool.WorkId).IsEqualTo(loserGrant.WorkId);
        bool finishedLoser = await second.FinishWithGrantAsync(loserInSecondPool, loserGrant);
        await Assert.That(finishedLoser).IsTrue();
        await CensusAsync("the last finish", 0, 0);

        bool again = await second.ReleaseKernelSlotAsync(Tenant, loserGrant.WorkId, loserGrant.Lease!.LeaseId);
        await Assert.That(again).IsFalse();
        await CensusAsync("a second release in the store", 0, 0);
        await Assert.That(first.QueuedLaneDepth).IsEqualTo(0);
        await Assert.That(second.QueuedLaneDepth).IsEqualTo(0);
    }

    /// <summary>
    /// The carrier route of DR-8 at the kernel level. Run <c>a</c> goes from the plain pool <c>p1</c> to the fairness pool
    /// <c>p3</c>, which needs a carrier: the cross-pool call writes the allocator intent row and its pending row in the
    /// commit of the step, and no queue row, no slot and no kernel lease. The allocator grants the carrier lease. A
    /// same-pool successor in <c>p3</c> rotates that carrier (<c>hand_off_v2</c>). The carried step then goes back to
    /// <c>p1</c> with a reserved place: the call completes the intent and grants the kernel lease of <c>p1</c> in the same
    /// commit, and the run finishes there. Run <c>b</c> is a step with retry in the plain pool <c>p1</c>: its same-pool
    /// successor takes the same call, gets an intent in <c>p1</c>, is granted by the allocator, and finishes through
    /// <c>finish_carriers_v2</c>. The broken control is a copy of <c>hand_off_cross_pool_v1</c> that also writes the queue
    /// row of a carrier target, as the function did before task 4.1. Detects: a carrier successor that a queued claim can
    /// take, a carrier that leaks a pool place or an open intent, and a carrier source that is not completed.
    /// </summary>
    /// <param name="brokenStore">True to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ARunCrossesAPlainPoolAndACarrierPoolInBothDirections(bool brokenStore)
    {
        await using var db = await LaneDatabase.CreateAsync();
        await db.ExecuteAsync(CarrierPools);
        if (brokenStore)
        {
            await db.ReplaceInFunctionAsync("hand_off_cross_pool_v1", "ELSIF v_carrier IS NULL THEN", "ELSE");
        }

        var violations = await RunCarrierRouteAsync(db);
        if (brokenStore)
        {
            await Assert.That(violations).Contains("a carrier target has a queue row: a@p3/3")
                .Because("the broken copy writes the queue row of the carrier target, and the case sees it");
            return;
        }

        await Assert.That(violations).IsEmpty();
    }

    /// <summary>
    /// The carrier route reserves what the allocator reserves. For each kind of pool that needs a carrier (FIFO,
    /// fairness, pool-wide virtual rank, relaxed stripes and a quota pool), the allocator records one request through its
    /// own admission path, and the kernel moves one run to the same pool through <c>hand_off_cross_pool_v1</c>. Both
    /// intent rows and both pending rows must agree on the pool, the dispatch policy columns, the fairness key, the
    /// deadline, the generation and the lease marks (<c>supervisor_waiting</c>, the fast claim and the foreign lease) that
    /// the supervisor and the carrier rotation and park statements of task 0.3 read. The pool row is configured by the
    /// reservation of the allocator, so the kernel item also passes the configuration check of that pool. The deadline of
    /// the carrier row is the clock sample of its commit plus the admission window, never a host instant (U-16). Detects:
    /// a carrier intent that the allocator of that pool would order or count in another way, a row form that those
    /// statements refuse (B-17), and a stored deadline that does not come from the sample.
    /// </summary>
    /// <param name="kind">The kind of pool.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("fifo")]
    [Arguments("fairness")]
    [Arguments("virtual")]
    [Arguments("striped")]
    [Arguments("quota")]
    public async Task TheCarrierRouteReservesWhatTheAllocatorReserves(string kind)
    {
        await using var db = await LaneDatabase.CreateAsync();
        string pool = "k_" + kind;
        AllocationLimits limits = kind switch
        {
            "fifo" => new AllocationLimits { Pool = 4, PerTenant = 4, FirstInFirstOut = true },
            "fairness" => new AllocationLimits { Pool = 4, PerTenant = 4, FairnessKey = new() { Pending = 4, Concurrency = 1 } },
            "virtual" => new AllocationLimits { Pool = 4, PerTenant = 4, VirtualPriority = new(TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(50), PoolWide: true) },
            "quota" => new AllocationLimits { Pool = 4, PerTenant = 4, Capacity = new TenantCapacityPolicy(1, CapacityMode.Protected, 4, [new(Tenant, 1, 4)]) },
            _ => new AllocationLimits { Pool = 4, PerTenant = 4, RelaxedPriority = new(4, 1) },
        };
        string? fairnessKey = kind == "fairness" ? "k" : null;
        var deadline = new DateTimeOffset(2099, 1, 1, 0, 0, 0, TimeSpan.Zero);
        await db.ExecuteAsync($"INSERT INTO bifrost_allocation.pool (pool) VALUES ('{pool}'); SELECT kt.start('a', 100);");
        var allocator = new PostgresAllocator();
        var control = new AllocationRequest(Tenant, "control", 1, U(900), pool, "control-op", "{}", deadline) { FairnessKey = fairnessKey };
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Direct))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await allocator.SetGenerationAsync(tx, Tenant, "control", 1);
            await Assert.That(await allocator.RecordWorkflowIntentAsync(tx, control, Pending, 0, limits)).IsEqualTo(IntentStatus.Recorded);
            await FencedCommit.CommitOnceAsync(tx);
        }

        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));
        var carried = new AllocationRequest(Tenant, "wf:flow@1:a", 1, U(901), pool, "carried-op", "{}", deadline) { FairnessKey = fairnessKey };
        var outcome = await kernel.CrossPoolAsync(
            new LeasedRun("a", 1, 1, U(102), U(103)),
            new CrossPoolTarget(pool, Pending, limits, Reserved: false, CarrierIntent.For(carried, Pending, limits, TimeSpan.FromHours(1))));
        await Assert.That(Describe(outcome)).IsEqualTo("carried");

        const string Policy = """
            SELECT string_agg(concat_ws('/', i.pool, i.generation, i.deadline = p.dispatch_deadline, COALESCE(i.fairness_key, '-'), i.is_continuation,
                       i.work_id IS NULL, p.priority, p.dispatch_key, p.dispatch_stripe, p.virtual_time IS NULL,
                       p.dispatch_rank = COALESCE(p.virtual_time, -p.priority), p.dispatch_generation,
                       p.dispatch_scope = i.scope, COALESCE(i.supervisor_waiting::text, 'null'), i.fast_claim, i.ever_leased,
                       i.foreign_leased, i.revision, i.first_grant_after IS NULL), ' ; ' ORDER BY i.invocation_id)
            FROM bifrost_allocation.intent AS i
            JOIN bifrost_allocation.workflow_pending AS p ON p.tenant = i.tenant AND p.invocation_id = i.invocation_id
            """;
        string rows = await db.TextAsync(Policy);
        string[] both = rows.Split(" ; ");
        await Assert.That(both.Length).IsEqualTo(2).Because(rows);
        await Assert.That(both[1]).IsEqualTo(both[0]).Because("the carrier route and the allocator reserve the same row for a pool of kind " + kind);
        string window = await db.TextAsync("""
            SELECT (i.deadline - wr.updated_at)::text
            FROM bifrost_allocation.intent AS i, bifrost_server.workflow_run AS wr
            WHERE i.invocation_id = kt.u(901) AND wr.scope = 'a'
            """);
        await Assert.That(window).IsEqualTo("01:00:00").Because("the function adds the admission window to the sample of its commit");
    }

    /// <summary>
    /// The carrier route refuses what the allocator refuses, and writes nothing. The pool <c>r</c> is configured and
    /// filled by one reservation of the allocator. Then the kernel moves run <c>a</c> to that pool with a carrier intent
    /// that the allocator would refuse: <c>config</c> names other fairness limits than the pool row, <c>pool</c> reaches
    /// the pending ceiling of the pool, <c>tenant</c> the ceiling of the tenant, <c>key</c> the ceiling of the fairness
    /// key, and <c>class</c> the ceiling of a lower work class (a watermark). The outcome must be the closed refusal, the
    /// run must keep its revision, its lease and its slot, and no intent or pending row may be added. The allocator, given
    /// the same request, must also refuse it. The broken control is a copy of <c>hand_off_cross_pool_v1</c> that skips the
    /// admission check: it carries the run, and the case sees it. Detects: a kernel carrier intent that loses the pool
    /// policy or the pending ceilings of the allocator, and a refusal that writes.
    /// </summary>
    /// <param name="kind">The refusal.</param>
    /// <param name="brokenStore">True to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("config", false)]
    [Arguments("pool", false)]
    [Arguments("tenant", false)]
    [Arguments("key", false)]
    [Arguments("class", false)]
    [Arguments("config", true)]
    [Arguments("pool", true)]
    [Arguments("key", true)]
    public async Task TheCarrierRouteRefusesWhatTheAllocatorRefusesAndWritesNothing(string kind, bool brokenStore)
    {
        await using var db = await LaneDatabase.CreateAsync();
        if (brokenStore)
        {
            await db.ReplaceInFunctionAsync("hand_off_cross_pool_v1", "IF v_refusal IS NOT NULL THEN", "IF false THEN");
        }

        var deadline = new DateTimeOffset(2099, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var fair = new AllocationLimits { Pool = 4, PerTenant = 4, FairnessKey = new() { Pending = 1, Concurrency = 1 } };
        var plain = new AllocationLimits { Pool = 4, PerTenant = 4, FirstInFirstOut = true };
        WorkflowPendingLimits configured = kind switch
        {
            "pool" => new() { Pool = 1, PerTenant = 10 },
            "tenant" => new() { Pool = 10, PerTenant = 1 },
            "class" => new() { Pool = 2, PerTenant = 10, ClassWatermarks = new DurableClassWatermarks { Batch = 0.5, Default = 0.5 } },
            _ => new() { Pool = 10, PerTenant = 10 },
        };
        AllocationLimits configuredLimits = kind is "config" or "key" ? fair : plain;
        AllocationLimits kernelLimits = kind == "config"
            ? new AllocationLimits { Pool = 4, PerTenant = 4, FairnessKey = new() { Pending = 2, Concurrency = 1 } }
            : configuredLimits;
        string? key = configuredLimits.FairnessKey is null ? null : "k";
        PoolWorkClass workClass = kind == "class" ? PoolWorkClass.Batch : PoolWorkClass.Default;

        await db.ExecuteAsync("INSERT INTO bifrost_allocation.pool (pool) VALUES ('r'); SELECT kt.start('a', 100);");
        var allocator = new PostgresAllocator();
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Direct))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await allocator.SetGenerationAsync(tx, Tenant, "control", 1);
            var control = new AllocationRequest(Tenant, "control", 1, U(900), "r", "control-op", "{}", deadline) { FairnessKey = key };
            await Assert.That(await allocator.RecordWorkflowIntentAsync(tx, control, configured, 0, configuredLimits)).IsEqualTo(IntentStatus.Recorded);
            await FencedCommit.CommitOnceAsync(tx);
        }

        var request = new AllocationRequest(Tenant, "wf:flow@1:a", 1, U(901), "r", "carried-op", "{}", deadline) { FairnessKey = key, WorkClass = workClass };
        string allocatorDecision;
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Direct))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            try
            {
                allocatorDecision = (await allocator.RecordWorkflowIntentAsync(tx, request, configured, 0, kernelLimits)).ToString();
            }
            catch (InvalidOperationException)
            {
                allocatorDecision = "refused";
            }

            await tx.RollbackAsync();
        }

        await Assert.That(allocatorDecision).IsNotEqualTo(nameof(IntentStatus.Recorded)).Because("the allocator refuses this request");
        string before = await db.TextAsync(Census);
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));
        string outcome = Describe(await kernel.CrossPoolAsync(
            new LeasedRun("a", 1, 1, U(102), U(103)),
            new CrossPoolTarget("r", configured, kernelLimits, Reserved: false, CarrierIntent.For(request, configured, kernelLimits, TimeSpan.FromHours(1)))));
        if (brokenStore)
        {
            await Assert.That(outcome).IsEqualTo("carried").Because("the broken copy skips the admission check, and the case sees it");
            await Assert.That(await db.TextAsync(Census)).IsNotEqualTo(before);
            return;
        }

        await Assert.That(outcome).IsEqualTo(kind == "config" ? "refused: PoolMismatch" : "refused: PendingOverloaded");
        await Assert.That(await db.TextAsync(Census)).IsEqualTo(before).Because("a refused carrier intent writes nothing");
    }

    /// <summary>
    /// A carrier intent whose invocation is not the prepared invocation of the transition is refused before anything is
    /// sent: the staged dispatch of the successor names the prepared invocation, so an intent with another id would carry
    /// a step that no dispatch refers to. Detects: a carrier route that prefers the id of the intent over the prepared id.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ACarrierIntentOfAnotherInvocationThanThePreparedOneSendsNothing()
    {
        await using var db = await LaneDatabase.CreateAsync();
        await db.ExecuteAsync(CarrierPools + "SELECT kt.start('a', 100);");
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));
        var deadline = new DateTimeOffset(2099, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var request = new AllocationRequest(Tenant, "wf:flow@1:a", 1, U(110), "p3", "a-second", "{}", deadline) { FairnessKey = "k" };
        var target = new CrossPoolTarget("p3", Pending, Fair, Reserved: false, CarrierIntent.For(request, Pending, Fair, TimeSpan.FromHours(1)));
        string before = await db.TextAsync(Census);
        long exchanges = db.Exchanges;
        foreach (Guid? prepared in new Guid?[] { U(111), null })
        {
            await Assert.That(() => kernel.CrossPoolPreparedAsync(new LeasedRun("a", 1, 1, U(102), U(103)), target, prepared))
                .Throws<ArgumentException>();
        }

        await Assert.That(db.Exchanges - exchanges).IsEqualTo(0);
        await Assert.That(await db.TextAsync(Census)).IsEqualTo(before);
        await Assert.That(CarrierIntent.TryReadKernelPayload(
            "{\"bifrost.kernel.run\":{\"w\":\"flow\",\"v\":\"bad\",\"s\":\"a\"}}",
            out _,
            out _,
            out _)).IsFalse();
        await Assert.That(Describe(await kernel.CrossPoolPreparedAsync(new LeasedRun("a", 1, 1, U(102), U(103)), target, U(110))))
            .IsEqualTo("carried").Because("the same intent with the prepared invocation is carried");
    }

    /// <summary>What a refused or unsent carrier hand-off must leave as it was: the run, its slot, the intents and the pending rows.</summary>
    private const string Census = """
        SELECT concat_ws(' ',
            (SELECT string_agg(scope || '=' || revision || '/' || COALESCE(lease_id::text, '-'), ',' ORDER BY scope) FROM bifrost_server.workflow_run),
            (SELECT count(*) FROM bifrost_server.workflow_slot),
            (SELECT count(*) FROM bifrost_allocation.intent),
            (SELECT count(*) FROM bifrost_allocation.workflow_pending),
            (SELECT count(*) FROM bifrost_server.workflow_queue))
        """;

    /// <summary>
    /// A carrier hand-off whose plan has no deadline: the kernel sends none, and <c>hand_off_v2</c> stores its own clock
    /// sample plus one hour, so the stored deadline is exactly one hour after the sample that also starts the new lease
    /// (U-16, DR-4). The host clock of the kernel is ten minutes ahead. The broken control sends the host time plus one
    /// hour, as the kernel did before task 4.1: the stored deadline is then ten minutes late, and the case sees it.
    /// Detects: a carrier deadline that follows the clock of the host.
    /// </summary>
    /// <param name="brokenControl">True to send the host time, the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AHostClockTenMinutesWrongMovesNoDeadlineThatACarrierHandOffStores(bool brokenControl)
    {
        await using var db = await LaneDatabase.CreateAsync();
        await db.ExecuteAsync("""
            SELECT kt.start('a', 100);
            SELECT bifrost_server.materialize_carrier_v2('t', kt.u(101), 1, kt.u(102), kt.u(103));
            """);
        var kernel = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false))
        {
            CarrierDeadlineFromHostClock = brokenControl ? new SkewedClock(TimeSpan.FromMinutes(10)) : null,
        };

        AllocatedWorkGrant? next = await kernel.CarrierHandOffAsync(new LeasedRun("a", 1, 1, U(102), U(103)), U(101));
        await Assert.That(next).IsNotNull();
        await Assert.That(next!.KernelLease).IsFalse();
        string stored = await db.TextAsync(
            "SELECT (deadline - (lease_expires_at - interval '1 minute'))::text FROM bifrost_allocation.intent WHERE work_id = kt.u(102)");
        if (brokenControl)
        {
            await Assert.That(stored).IsNotEqualTo("01:00:00").Because("the host time plus one hour is not the sample plus one hour");
            await Assert.That(TimeSpan.Parse(stored, System.Globalization.CultureInfo.InvariantCulture)).IsGreaterThan(TimeSpan.FromMinutes(69));
            return;
        }

        await Assert.That(stored).IsEqualTo("01:00:00").Because("the function adds one hour to the sample that starts the new lease");
    }

    /// <summary>
    /// The intake of a pool that needs a carrier takes only the intents of kernel runs, in the order of the pool, and a
    /// fresh kernel takes back a carrier whose lease ended (U-12). FIFO pool <c>q</c> holds the intent of a document run
    /// first, then the carried step of kernel run <c>a</c> that the carrier route wrote. The intake takes nothing while the
    /// document intent is at the head. When the document path has taken its intent, the intake grants the carried step:
    /// the typed claim names the carrier work and lease, the grant is a carrier grant, and the state comes from the run
    /// row. The host that took it stops. Its lease ends, and a fresh kernel with empty queues takes it back with a new
    /// lease and a recovered attempt. The finish of the old lease (a stale callback) writes nothing, and the finish of the
    /// new lease ends the run.
    /// </summary>
    /// <remarks>
    /// Broken control: an intake that takes the head of the pool whatever its payload grants the document intent, and the
    /// case sees it.
    /// </remarks>
    /// <param name="broken">True to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task APoolKernelTakesOnlyTheIntentsOfKernelRunsAndAFreshKernelTakesBackALostCarrier(bool broken)
    {
        await using var db = await LaneDatabase.CreateAsync();
        var fifo = new AllocationLimits { Pool = 4, PerTenant = 4, FirstInFirstOut = true };
        var deadline = new DateTimeOffset(2099, 1, 1, 0, 0, 0, TimeSpan.Zero);
        await db.ExecuteAsync("INSERT INTO bifrost_allocation.pool (pool) VALUES ('q'); SELECT kt.start('a', 100);");
        var allocator = new PostgresAllocator();
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Direct))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await allocator.SetGenerationAsync(tx, Tenant, "document", 1);
            var document = new AllocationRequest(Tenant, "document", 1, U(900), "q", "document-op", "{\"visit\":\"document\"}", deadline);
            await Assert.That(await allocator.RecordWorkflowIntentAsync(tx, document, Pending, 0, fifo)).IsEqualTo(IntentStatus.Recorded);
            await FencedCommit.CommitOnceAsync(tx);
        }

        var run = new WorkflowKernel.Run(Workflow, 1, "a", "dep", "digest", 1);
        var carried = new AllocationRequest(Tenant, "wf:flow@1:a", 1, U(110), "q", "a-carried", CarrierIntent.KernelPayload(run), deadline);
        var p1 = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));
        await Assert.That(Describe(await p1.CrossPoolAsync(
            new LeasedRun("a", 1, 1, U(102), U(103)),
            new CrossPoolTarget("q", Pending, fifo, Reserved: false, CarrierIntent.For(carried, Pending, fifo, TimeSpan.FromHours(1)))))).IsEqualTo("carried");

        var first = new LaneKernel(db.Lanes, "q", fifo, new LanePool(8, releaseTwice: false)) { CarrierIntakeTakesAnyIntent = broken };
        var none = (await first.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None)).Steps;
        string granted = await db.TextAsync(
            "SELECT string_agg(invocation_id::text || '=' || (work_id IS NOT NULL), ',' ORDER BY invocation_id) FROM bifrost_allocation.intent WHERE pool = 'q'");
        if (broken)
        {
            await Assert.That(granted).Contains(U(900) + "=true")
                .Because("the broken intake takes the document intent at the head of the pool, and the case sees it");
            return;
        }

        await Assert.That(none.Count).IsEqualTo(0);
        await Assert.That(granted).IsEqualTo($"{U(110)}=false,{U(900)}=false").Because("the head of the pool is a document intent");

        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Direct))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var (_, result) = await allocator.GrantNextWorkflowAsync(
                tx, "q", fifo, static (_, _) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.MaxValue), CancellationToken.None);
            await Assert.That(result.Receipt?.InvocationId).IsEqualTo(U(900));
            await FencedCommit.CommitOnceAsync(tx);
        }

        var taken = (await first.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None)).Steps;
        await Assert.That(taken.Count).IsEqualTo(1);
        var step = taken[0];
        await Assert.That(step.Step.Grant.KernelLease).IsFalse();
        await Assert.That(step.Step.Grant.InvocationId).IsEqualTo(U(110));
        await Assert.That(step.Claim.Work.Value).IsEqualTo(step.Step.Grant.WorkId);
        await Assert.That(step.Claim.Lease.Value).IsEqualTo(step.Step.Grant.Lease!.LeaseId);
        await Assert.That(step.Step.Grant.RecoveredAttempt).IsNull();
        await Assert.That($"{step.Step.Run.Scope}/{step.Step.Revision}/{step.Step.CurrentNode}/{step.Address.Scope}").IsEqualTo("a/2/second/wf:flow@1:a");
        var again = await first.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None);
        await Assert.That(again.Steps.Count).IsEqualTo(0).Because("a live carrier is not taken again");
        await Assert.That(again.EarliestLiveExpiry).IsNotNull();
        var leaseLag = (again.EarliestLiveExpiry!.Value - step.Step.Grant.Lease!.ExpiresAt).TotalMilliseconds;
        await Assert.That(leaseLag).IsGreaterThanOrEqualTo(0.0).And.IsLessThan(1.0)
            .Because("the pool timer must wake at the first whole millisecond at or after lease expiry");

        await db.ExecuteAsync($"UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE work_id = '{step.Step.Grant.WorkId}'");
        var fresh = new LaneKernel(db.Lanes, "q", fifo, new LanePool(8, releaseTwice: false));
        var back = (await fresh.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None)).Steps;
        await Assert.That(back.Count).IsEqualTo(1);
        await Assert.That(back[0].Step.Grant.WorkId).IsEqualTo(step.Step.Grant.WorkId);
        await Assert.That(back[0].Claim.Lease.Value).IsNotEqualTo(step.Claim.Lease.Value);
        await Assert.That(back[0].Step.Grant.RecoveredAttempt).IsNotNull();

        await Assert.That(await fresh.CarrierFinishAsync(new LeasedRun("a", 1, 2, step.Step.Grant.WorkId, step.Claim.Lease.Value), U(110))).IsFalse()
            .Because("the finish of the lost lease is a stale callback and writes nothing");
        await Assert.That(await fresh.CarrierFinishAsync(new LeasedRun("a", 1, 2, back[0].Step.Grant.WorkId, back[0].Claim.Lease.Value), U(110))).IsTrue();
        await Assert.That(await db.TextAsync("""
            SELECT concat_ws(' ',
                (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'a'),
                (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = 'q' AND outcome_kind IS NULL),
                (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = 'q'),
                (SELECT count(*) FROM bifrost_server.workflow_queue))
            """)).IsEqualTo("Completed/3 1 0 0").Because("the run ends, and only the document intent stays open");
    }

    /// <summary>
    /// The carried start (task 4.1 step (iv), DR-8): a run whose first step is in a pool that needs a carrier starts in one
    /// call of <c>start_carried_v1</c>. The commit writes the run at revision 1 with no lease and no active work, its
    /// checkpoint, the intent of the first step with the kernel payload and its pending row, and no slot or queue row. The
    /// intake of the pool then takes the step with a carrier grant, and the finish under that carrier ends the run with
    /// nothing open. A pool whose configuration differs from the descriptor refuses the start (16), and nothing is written.
    /// </summary>
    /// <remarks>
    /// Broken control: a copy of the function that skips its refusal starts the run in the pool that differs, and the
    /// case sees the rows.
    /// </remarks>
    /// <param name="mode">The case: <c>started</c>, <c>refused</c>, or <c>broken</c> for the refusal with the broken copy.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("started")]
    [Arguments("refused")]
    [Arguments("broken")]
    public async Task ACarriedStartWritesTheRunAndTheIntentOfItsFirstStepInOneCall(string mode)
    {
        await using var db = await LaneDatabase.CreateAsync();
        if (mode == "broken")
        {
            await db.ReplaceInFunctionAsync("start_carried_v1", "IF v_refusal IS NOT NULL THEN", "IF false THEN");
        }

        var fifo = new AllocationLimits { Pool = 4, PerTenant = 4, FirstInFirstOut = true };
        var deadline = new DateTimeOffset(2099, 1, 1, 0, 0, 0, TimeSpan.Zero);
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Direct))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await new PostgresAllocator().ConfigureWorkflowPoolAsync(
                tx, "q", Pending, mode == "started" ? fifo : new AllocationLimits { Pool = 4, PerTenant = 4 }, CancellationToken.None);
            await FencedCommit.CommitOnceAsync(tx);
        }

        const string StartCensus = """
            SELECT concat_ws(' ',
                (SELECT COALESCE(string_agg(status || '/' || revision || '/' || (lease_id IS NULL) || '/' || (active_work_id IS NULL), ','), '-') FROM bifrost_server.workflow_run WHERE scope = 's'),
                (SELECT count(*) FROM bifrost_server.workflow_checkpoint AS c JOIN bifrost_server.workflow_run AS r ON r.run_id = c.run_id WHERE r.scope = 's'),
                (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = 'q' AND starts_with(payload, '{"bifrost.kernel.run":') AND outcome_kind IS NULL),
                (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = 'q'),
                (SELECT count(*) FROM bifrost_server.workflow_slot),
                (SELECT count(*) FROM bifrost_server.workflow_queue),
                (SELECT count(*) FROM bifrost_allocation.generation WHERE scope = 'wf:flow@1:s'))
            """;
        var run = new WorkflowKernel.Run(Workflow, 1, "s", "dep", "digest", 1);
        var request = new AllocationRequest(Tenant, "wf:flow@1:s", 1, U(120), "q", "s-first", CarrierIntent.KernelPayload(run), deadline);
        var q = new LaneKernel(db.Lanes, "q", fifo, new LanePool(8, releaseTwice: false));
        var carrier = CarrierIntent.For(request, Pending, fifo, TimeSpan.FromHours(1));
        if (mode == "refused")
        {
            await Assert.ThrowsAsync<WorkflowKernel.QueueFullException>(() => q.StartCarriedAsync("s", carrier));
            await Assert.That(await db.TextAsync(StartCensus)).IsEqualTo("- 0 0 0 0 0 0").Because("a refused carried start writes nothing");
            return;
        }

        var started = await q.StartCarriedAsync("s", carrier);
        if (mode == "broken")
        {
            await Assert.That(await db.TextAsync(StartCensus)).IsNotEqualTo("- 0 0 0 0 0 0")
                .Because("the broken copy skips the refusal and starts the run in a pool that differs, and the case sees it");
            return;
        }

        await Assert.That(started.Scope).IsEqualTo("s");
        await Assert.That(await db.TextAsync(StartCensus)).IsEqualTo("Running/1/true/true 1 1 1 0 0 1")
            .Because("one call writes the run with no lease, its checkpoint, the intent and its pending row, and no slot or queue row");
        var taken = (await q.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None)).Steps;
        await Assert.That(taken.Count).IsEqualTo(1);
        await Assert.That($"{taken[0].Step.Grant.InvocationId}/{taken[0].Step.Revision}/{taken[0].Step.CurrentNode}/{taken[0].Step.Grant.KernelLease}")
            .IsEqualTo($"{U(120)}/1/first/False");
        await Assert.That(await q.CarrierFinishAsync(new LeasedRun("s", 1, 1, taken[0].Step.Grant.WorkId, taken[0].Claim.Lease.Value), U(120))).IsTrue();
        await Assert.That(await db.TextAsync(StartCensus)).IsEqualTo("Completed/2/true/true 2 0 0 0 0 1")
            .Because("the finish under the carrier ends the run and leaves nothing open");
    }

    /// <summary>
    /// Each lease operation of a carried step has a carrier form that settles on its intent row under the expected claim
    /// (task 4.1 step (ii), U-10, DR-8). Kernel run <c>a</c> is carried into FIFO pool <c>q</c> and the intake grants it.
    /// The retry rotation gives the carrier a new lease and adds one to the attempt of the run; the old lease is then stale
    /// for every form. The park for a delayed retry (the worked example of U-10, defect B-17) clears the lease, writes the
    /// due time as the sample of the function plus the delay, and writes <c>supervisor_waiting = false</c>; the intake does
    /// not take it before it is due and reports its due time, and takes it when it is due with the attempt of the run and
    /// no retry mark. The yield gives the carrier back until its recheck in the same way. The release and the drain expiry
    /// let a live carrier lapse, and a fresh intake takes it back. The finish of the last lease ends the run.
    /// </summary>
    /// <remarks>
    /// Broken control: the forms of a kernel lease, which a carried step used before this step, address the run row. A
    /// carried step holds no kernel lease, so the park and the rotation change nothing, the carrier keeps its lease, and
    /// the case sees that no retry was parked.
    /// </remarks>
    /// <param name="broken">True to run the broken control.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task EachLeaseOperationOfACarriedStepSettlesOnItsCarrierUnderTheExpectedClaim(bool broken)
    {
        await using var db = await LaneDatabase.CreateAsync();
        var fifo = new AllocationLimits { Pool = 4, PerTenant = 4, FirstInFirstOut = true };
        var deadline = new DateTimeOffset(2099, 1, 1, 0, 0, 0, TimeSpan.Zero);
        await db.ExecuteAsync("INSERT INTO bifrost_allocation.pool (pool) VALUES ('q'); SELECT kt.start('a', 100);");
        var allocator = new PostgresAllocator();
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Direct))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await allocator.SetGenerationAsync(tx, Tenant, "document", 1);
            var document = new AllocationRequest(Tenant, "document", 1, U(900), "q", "document-op", "{\"visit\":\"document\"}", deadline);
            await Assert.That(await allocator.RecordWorkflowIntentAsync(tx, document, Pending, 0, fifo)).IsEqualTo(IntentStatus.Recorded);
            var (_, granted) = await allocator.GrantNextWorkflowAsync(
                tx, "q", fifo, static (_, _) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.MaxValue), CancellationToken.None);
            await Assert.That(granted.Receipt?.InvocationId).IsEqualTo(U(900)).Because("the allocator reservation configures pool q");
            await FencedCommit.CommitOnceAsync(tx);
        }

        var run = new WorkflowKernel.Run(Workflow, 1, "a", "dep", "digest", 1);
        var carriedRequest = new AllocationRequest(Tenant, "wf:flow@1:a", 1, U(110), "q", "a-carried", CarrierIntent.KernelPayload(run), deadline);
        var p1 = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));
        await Assert.That(Describe(await p1.CrossPoolAsync(
            new LeasedRun("a", 1, 1, U(102), U(103)),
            new CrossPoolTarget("q", Pending, fifo, Reserved: false, CarrierIntent.For(carriedRequest, Pending, fifo, TimeSpan.FromHours(1)))))).IsEqualTo("carried");

        var kernel = new LaneKernel(db.Lanes, "q", fifo, new LanePool(8, releaseTwice: false));
        var taken = (await kernel.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None)).Steps;
        await Assert.That(taken.Count).IsEqualTo(1);
        var step = taken[0];
        Guid work = step.Step.Grant.WorkId;
        string carrier = $"(SELECT COALESCE(lease_id::text, '-') || '/' || COALESCE(supervisor_retry_at::text, '-') || '/' || COALESCE(external_recheck_at::text, '-') FROM bifrost_allocation.intent WHERE work_id = '{work}')";
        WorkflowKernel.CarrierStepClaim ClaimOf(WorkflowKernel.CarriedStep held) =>
            new(held.Step.Run, held.Step.Revision, held.Address, held.Claim);

        if (broken)
        {
            bool parkedOnRun = await kernel.TryParkRetryBackoffAsync(step.Step.Grant, step.Step.Grant.Lease!, step.Step.Run, step.Step.Revision, "q", TimeSpan.FromHours(1), CancellationToken.None);
            var rotatedOnRun = await kernel.TryRotateKernelLeaseForRetryAsync(step.Step.Grant, step.Step.Grant.Lease!, step.Step.Run, CancellationToken.None);
            await Assert.That(parkedOnRun || rotatedOnRun is not null).IsFalse()
                .Because("the forms of a kernel lease find no kernel lease on a carried run, so nothing settles");
            await Assert.That(await db.TextAsync("SELECT " + carrier)).IsEqualTo($"{step.Claim.Lease.Value}/-/-")
                .Because("the carrier keeps its lease and no retry is parked, and the case sees it");
            return;
        }

        var held = ClaimOf(step);
        var rotated = await kernel.TryRotateCarrierForRetryAsync(held with { ExpectedRevision = held.ExpectedRevision + 1 }, CancellationToken.None);
        await Assert.That(rotated).IsNull().Because("a claim of another revision is stale");
        rotated = await kernel.TryRotateCarrierForRetryAsync(held, CancellationToken.None);
        await Assert.That(rotated).IsNotNull();
        await Assert.That(rotated!.WorkId).IsEqualTo(work);
        await Assert.That(await db.TextAsync("SELECT " + carrier + " || ' ' || (SELECT attempt FROM bifrost_server.workflow_run WHERE scope = 'a')"))
            .IsEqualTo($"{rotated.LeaseId}/-/- 1").Because("the carrier holds the new lease and the run counts the attempt");
        var current = held with { Claim = new WorkflowKernel.CarrierLeaseClaim(held.Claim.Work, WorkflowKernel.LeaseId.From(rotated.LeaseId)) };

        await Assert.That(await kernel.TryParkCarrierForRetryAsync(held, TimeSpan.FromHours(1), CancellationToken.None)).IsNull()
            .Because("the lease that the rotation replaced is stale");
        await Assert.That(await kernel.TryYieldCarrierAsync(held, TimeSpan.FromHours(1), CancellationToken.None)).IsNull();
        await Assert.That(await kernel.ReleaseCarriersAsync([(held.Address, held.Claim)])).IsEqualTo(0);

        var due = await kernel.TryParkCarrierForRetryAsync(current, TimeSpan.FromHours(1), CancellationToken.None);
        await Assert.That(due).IsNotNull();
        await Assert.That(await db.TextAsync($"""
            SELECT concat_ws(' ', i.lease_id IS NULL, i.lease_expires_at IS NULL, (i.supervisor_retry_at - r.updated_at)::text,
                   i.supervisor_retry_at = i.external_recheck_at, i.supervisor_waiting::text, r.attempt)
            FROM bifrost_allocation.intent AS i
            CROSS JOIN bifrost_server.workflow_run AS r
            WHERE i.work_id = '{work}' AND r.scope = 'a'
            """)).IsEqualTo("t t 01:00:00 t false 2")
            .Because("the park clears the lease, adds the delay to its own sample, writes supervisor_waiting false and counts the attempt");
        var before = await kernel.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None);
        await Assert.That(before.Steps.Count).IsEqualTo(0).Because("a parked retry is not taken before it is due");
        var retryLag = (before.EarliestLiveExpiry!.Value - due!.Value).TotalMilliseconds;
        await Assert.That(retryLag).IsGreaterThanOrEqualTo(0.0).And.IsLessThan(1.0)
            .Because("the pool timer must wake at the first whole millisecond at or after the retry is due");

        await db.ExecuteAsync($"UPDATE bifrost_allocation.intent SET supervisor_retry_at = clock_timestamp() - interval '1 second', external_recheck_at = clock_timestamp() - interval '1 second' WHERE work_id = '{work}'");
        var retried = (await kernel.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None)).Steps;
        await Assert.That(retried.Count).IsEqualTo(1).Because("the due retry is taken");
        await Assert.That(retried[0].Step.Grant.RecoveredAttempt).IsEqualTo(2);
        await Assert.That(retried[0].Step.Grant.WorkId).IsEqualTo(work);
        await Assert.That(await db.TextAsync("SELECT " + carrier)).IsEqualTo($"{retried[0].Claim.Lease.Value}/-/-")
            .Because("the claim of the due retry clears its marks");

        var yielded = await kernel.TryYieldCarrierAsync(ClaimOf(retried[0]), TimeSpan.FromHours(1), CancellationToken.None);
        await Assert.That(yielded).IsNotNull();
        await Assert.That(await db.TextAsync($"SELECT concat_ws(' ', lease_id IS NULL, supervisor_retry_at IS NULL, external_recheck_at = '{yielded!.Value:O}'::timestamptz) FROM bifrost_allocation.intent WHERE work_id = '{work}'"))
            .IsEqualTo("t t t");
        await Assert.That((await kernel.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None)).Steps.Count).IsEqualTo(0)
            .Because("a yielded carrier is not taken before its recheck");
        await db.ExecuteAsync($"UPDATE bifrost_allocation.intent SET external_recheck_at = clock_timestamp() - interval '1 second' WHERE work_id = '{work}'");
        var rechecked = (await kernel.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None)).Steps;
        await Assert.That(rechecked.Count).IsEqualTo(1);

        await Assert.That(await kernel.ReleaseCarriersAsync([(rechecked[0].Address, rechecked[0].Claim)])).IsEqualTo(1)
            .Because("the release lets the live carrier lapse");
        var released = (await kernel.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None)).Steps;
        await Assert.That(released.Count).IsEqualTo(1).Because("the next intake takes a released carrier back");

        await Assert.That(await kernel.ReleaseCarriersAsync([(rechecked[0].Address, rechecked[0].Claim), (released[0].Address, released[0].Claim)])).IsEqualTo(1)
            .Because("the drain expiry lapses only the carrier whose claim is live");
        var drained = (await kernel.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None)).Steps;
        await Assert.That(drained.Count).IsEqualTo(1);

        await Assert.That(await kernel.CarrierFinishAsync(new LeasedRun("a", 1, 2, work, released[0].Claim.Lease.Value), U(110))).IsFalse();
        await Assert.That(await kernel.CarrierFinishAsync(new LeasedRun("a", 1, 2, work, drained[0].Claim.Lease.Value), U(110))).IsTrue();
        await Assert.That(await db.TextAsync("""
            SELECT concat_ws(' ',
                (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'a'),
                (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = 'q' AND outcome_kind IS NULL),
                (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = 'q'),
                (SELECT count(*) FROM bifrost_server.workflow_queue))
            """)).IsEqualTo("Completed/3 1 0 0").Because("the run ends through finish_carriers_v2, and only the document intent stays open");
    }

    /// <summary>
    /// The choices that a carried step pinned at its admission ride on its intent (task 4.1 step (v-b)). Kernel run
    /// <c>a</c> is carried into FIFO pool <c>q</c> by the cross-pool call, and run <c>s</c> starts there through
    /// <c>start_carried_v1</c>; both intents carry a pinned dependency, operation, external-work choice, submission policy,
    /// fairness key and inherited effect id. Each function stores the payload as the descriptor gives it, and the intake
    /// returns the same choices with each carried step, so a later reader never selects again. The grant maps the pinned
    /// external lifetime into the latest admission, as the document path does for a visit: with a lifetime so long that
    /// admission plus lifetime passes the last instant that the store can hold, the allocator does not grant the intent.
    /// </summary>
    /// <remarks>
    /// Broken control (<see cref="WorkflowKernel.CarrierIntakeIgnoresPinnedSelection"/>): the intake grants with no latest
    /// admission, as before this step, so the allocator grants the step that it must refuse, and the case sees it.
    /// </remarks>
    /// <param name="mode">The case: <c>bounded</c>, <c>overflow</c>, or <c>broken</c> for the overflow with the broken intake.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments("bounded")]
    [Arguments("overflow")]
    [Arguments("broken")]
    public async Task APinnedSelectionRidesOnTheIntentOfBothCarrierRoutesAndBoundsItsGrant(string mode)
    {
        await using var db = await LaneDatabase.CreateAsync();
        var fifo = new AllocationLimits { Pool = 4, PerTenant = 4, FirstInFirstOut = true };
        var deadline = new DateTimeOffset(2099, 1, 1, 0, 0, 0, TimeSpan.Zero);
        await db.ExecuteAsync("INSERT INTO bifrost_allocation.pool (pool) VALUES ('q'); SELECT kt.start('a', 100);");
        var allocator = new PostgresAllocator();
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Direct))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            await allocator.SetGenerationAsync(tx, Tenant, "document", 1);
            var document = new AllocationRequest(Tenant, "document", 1, U(900), "q", "document-op", "{\"visit\":\"document\"}", deadline);
            await Assert.That(await allocator.RecordWorkflowIntentAsync(tx, document, Pending, 0, fifo)).IsEqualTo(IntentStatus.Recorded);
            var (_, granted) = await allocator.GrantNextWorkflowAsync(
                tx, "q", fifo, static (_, _) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.MaxValue), CancellationToken.None);
            await Assert.That(granted.Receipt?.InvocationId).IsEqualTo(U(900)).Because("the allocator reservation configures pool q");
            await FencedCommit.CommitOnceAsync(tx);
        }

        TimeSpan lifetime = mode == "bounded" ? TimeSpan.FromMinutes(5) : TimeSpan.FromDays(365.0 * 9000);
        var pin = new PinnedSelection
        {
            DependencyKey = "provider",
            Operations = [new("supplier", "other")],
            ExternalWork = new Bifrost.Core.DispatchExternalWorkOptions(lifetime, retainDependencyPermit: true),
            Submission = new StandaloneSubmissionPolicy(deadline, null, WorkflowWorkClass.Default, MaximumFailures: 2),
            FairnessKey = "conversation/7",
            InheritedEffectId = U(77),
        };
        var crossRun = new WorkflowKernel.Run(Workflow, 1, "a", "dep", "digest", 1);
        var crossRequest = new AllocationRequest(Tenant, "wf:flow@1:a", 1, U(110), "q", "a-carried", CarrierIntent.KernelPayload(crossRun, pin), deadline);
        var p1 = new LaneKernel(db.Lanes, "p1", Wide, new LanePool(8, releaseTwice: false));
        await Assert.That(Describe(await p1.CrossPoolAsync(
            new LeasedRun("a", 1, 1, U(102), U(103)),
            new CrossPoolTarget("q", Pending, fifo, Reserved: false, CarrierIntent.For(crossRequest, Pending, fifo, TimeSpan.FromHours(1)))))).IsEqualTo("carried");
        var kernel = new LaneKernel(db.Lanes, "q", fifo, new LanePool(8, releaseTwice: false))
        {
            CarrierIntakeIgnoresPinnedSelection = mode == "broken",
        };
        if (mode == "bounded")
        {
            var startRun = new WorkflowKernel.Run(Workflow, 1, "s", "dep", "digest", 1);
            var startRequest = new AllocationRequest(Tenant, "wf:flow@1:s", 1, U(120), "q", "s-first", CarrierIntent.KernelPayload(startRun, pin), deadline);
            await kernel.StartCarriedAsync("s", CarrierIntent.For(startRequest, Pending, fifo, TimeSpan.FromHours(1)));
            await Assert.That(await db.TextAsync($"""
                SELECT string_agg((payload = CASE invocation_id WHEN '{U(110)}' THEN $${crossRequest.Payload}$$ ELSE $${startRequest.Payload}$$ END)::text, ',' ORDER BY invocation_id)
                FROM bifrost_allocation.intent WHERE pool = 'q' AND invocation_id IN ('{U(110)}', '{U(120)}')
                """)).IsEqualTo("true,true").Because("the cross-pool call and start_carried_v1 store the payload with its pinned choices");
        }

        var taken = (await kernel.ClaimCarriedStepsAsync("q", fifo, 4, TimeSpan.FromMinutes(1), 4, CancellationToken.None)).Steps;
        if (mode == "overflow")
        {
            await Assert.That(taken.Count).IsEqualTo(0)
                .Because("the pinned external lifetime gives a latest admission in the past, so the allocator does not grant the step");
            await Assert.That(await db.TextAsync($"SELECT (work_id IS NULL)::text || '/' || COALESCE(outcome_kind::text, '-') || '/' || (SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE invocation_id = '{U(110)}') FROM bifrost_allocation.intent WHERE invocation_id = '{U(110)}'")).IsEqualTo("true/-/1")
                .Because("the refused grant writes nothing: the intent stays ungranted with its pending row, and nothing is expired");
            return;
        }

        if (mode == "broken")
        {
            await Assert.That(taken.Count).IsEqualTo(1)
                .Because("the broken intake grants with no latest admission, and the case sees the grant that the allocator must refuse");
            return;
        }

        await Assert.That(taken.Count).IsEqualTo(2);
        await Assert.That(taken.All(step => step.Selection.Equals(pin))).IsTrue()
            .Because("the intake returns the pinned choices with each carried step");
        await Assert.That(taken[0].Selection.Describe()).IsEqualTo(pin.Describe());
    }

    /// <summary>The carrier pool of the route cases: <c>p3</c>, a fairness pool with one active run for each key.</summary>
    private const string CarrierPools = """
        INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, fairness_pending, fairness_concurrency)
        VALUES ('p3', 100, 100, 4, 1);
        """;

    private static readonly AllocationLimits Fair = new() { Pool = 4, PerTenant = 4, FairnessKey = new() { Pending = 4, Concurrency = 1 } };

    /// <summary>
    /// Runs the route of <see cref="ARunCrossesAPlainPoolAndACarrierPoolInBothDirections"/> and returns what is wrong:
    /// an outcome other than the expected one, a queue row of a carrier target, a pool place or an intent that is left
    /// open, and a run that does not finish.
    /// </summary>
    private static async Task<List<string>> RunCarrierRouteAsync(LaneDatabase db)
    {
        var violations = new List<string>();
        var allocator = new PostgresAllocator();
        var places1 = new LanePool(8, releaseTwice: false);
        var p1 = new LaneKernel(db.Lanes, "p1", Wide, places1);
        var p3 = new LaneKernel(db.Lanes, "p3", Fair, new LanePool(8, releaseTwice: false));
        var deadline = new DateTimeOffset(2099, 1, 1, 0, 0, 0, TimeSpan.Zero);
        await db.ExecuteAsync("SELECT kt.start('a', 100); SELECT kt.start('b', 200);");

        async Task CheckAsync(string step, string sql, string expected)
        {
            string actual = await db.TextAsync(sql);
            if (actual != expected)
            {
                violations.Add($"{step}: expected '{expected}', found '{actual}'");
            }
        }

        async Task QueueRowsAsync()
        {
            string queued = await db.TextAsync(
                "SELECT COALESCE(string_agg(scope || '@' || pool || '/' || queue_kind, ',' ORDER BY scope), '') FROM bifrost_server.workflow_queue");
            if (queued.Length > 0)
            {
                violations.Add("a carrier target has a queue row: " + queued);
            }
        }

        async Task<(Guid Work, Guid Lease)> GrantAsync(string pool, AllocationLimits limits, Guid invocation)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(db.Direct);
            var connection = connectionScope.Connection;
            await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            var (_, result) = await allocator.GrantNextWorkflowAsync(
                tx, pool, limits, static (_, _) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.MaxValue), CancellationToken.None);
            if (result.Receipt is not { } receipt || receipt.InvocationId != invocation)
            {
                violations.Add($"the allocator did not grant the intent {invocation} of pool {pool}: {result.Status}");
                return default;
            }

            AllocationLease? lease = await allocator.ClaimAsync(tx, Tenant, receipt.WorkId, TimeSpan.FromMinutes(1));
            await FencedCommit.CommitOnceAsync(tx);
            return (receipt.WorkId, lease!.LeaseId);
        }

        var toCarrier = new AllocationRequest(Tenant, "wf:flow@1:a", 1, U(110), "p3", "a-second", "{}", deadline) { FairnessKey = "k" };
        string first = Describe(await p1.CrossPoolAsync(
            new LeasedRun("a", 1, 1, U(102), U(103)),
            new CrossPoolTarget("p3", Pending, Fair, Reserved: true, CarrierIntent.For(toCarrier, Pending, Fair, TimeSpan.FromHours(1)))));
        if (first != "carried")
        {
            violations.Add("plain to carrier: " + first);
        }

        await QueueRowsAsync();
        await CheckAsync(
            "plain to carrier",
            """
            SELECT concat_ws(' ',
                (SELECT status || '/' || revision || '/' || (lease_id IS NULL) || '/' || (active_work_id IS NULL) FROM bifrost_server.workflow_run WHERE scope = 'a'),
                (SELECT count(*) FROM bifrost_server.workflow_slot WHERE scope = 'a'),
                (SELECT pool || '/' || (work_id IS NULL) || '/' || fairness_key FROM bifrost_allocation.intent WHERE invocation_id = kt.u(110)),
                (SELECT pool FROM bifrost_allocation.workflow_pending WHERE invocation_id = kt.u(110)),
                (SELECT string_agg(pool || '=' || active_count, ',' ORDER BY pool) FROM bifrost_allocation.pool))
            """,
            "Running/2/true/true 0 p3/true/k p3 p1=1,p2=0,p3=0");

        var (carrierWork, carrierLease) = await GrantAsync("p3", Fair, U(110));
        if (carrierWork == Guid.Empty)
        {
            return violations;
        }

        AllocatedWorkGrant? rotated = await p3.CarrierHandOffAsync(new LeasedRun("a", 1, 2, carrierWork, carrierLease), U(110));
        if (rotated is null || rotated.KernelLease)
        {
            violations.Add("the same-pool hand-off in the carrier pool did not rotate the carrier");
            return violations;
        }

        string back = Describe(await p3.CrossPoolAsync(
            new LeasedRun("a", 1, 3, carrierWork, rotated.Lease!.LeaseId),
            new CrossPoolTarget("p1", Pending, Wide, Reserved: true),
            carrierInvocation: U(110)));
        if (back != "admitted")
        {
            violations.Add("carrier to plain: " + back);
        }

        await CheckAsync(
            "carrier to plain",
            $"""
            SELECT concat_ws(' ',
                (SELECT outcome_kind || '/' || (lease_id IS NULL) FROM bifrost_allocation.intent WHERE work_id = '{carrierWork}'),
                (SELECT count(*) FROM bifrost_allocation.open_work WHERE pool = 'p3'),
                (SELECT status || '/' || revision || '/' || (lease_id IS NOT NULL) FROM bifrost_server.workflow_run WHERE scope = 'a'),
                (SELECT string_agg(scope || '@' || pool, ',' ORDER BY scope) FROM bifrost_server.workflow_slot))
            """,
            "1/true 0 Running/4/true a@p1,b@p1");

        LeasedRun aInP1 = (await db.ReadLeasedRunsAsync("a")).Single();
        if (!await p1.FinishAsync(aInP1, sideRecords: null))
        {
            violations.Add("run a did not finish in p1");
        }

        var retry = new AllocationRequest(Tenant, "wf:flow@1:b", 1, U(210), "p1", "b-retry", "{}", deadline);
        string same = Describe(await p1.CrossPoolAsync(
            new LeasedRun("b", 1, 1, U(202), U(203)),
            new CrossPoolTarget("p1", Pending, Wide, Reserved: false, CarrierIntent.For(retry, Pending, Wide, TimeSpan.FromHours(1)))));
        if (same != "carried")
        {
            violations.Add("same pool to a carrier: " + same);
        }

        await QueueRowsAsync();
        var (retryWork, retryLease) = await GrantAsync("p1", Wide, U(210));
        if (retryWork == Guid.Empty)
        {
            return violations;
        }

        if (!await p1.CarrierFinishAsync(new LeasedRun("b", 1, 2, retryWork, retryLease), U(210)))
        {
            violations.Add("run b did not finish through finish_carriers_v2");
        }

        await CheckAsync(
            "the end",
            """
            SELECT concat_ws(' ',
                (SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run),
                (SELECT count(*) FROM bifrost_server.workflow_slot),
                (SELECT count(*) FROM bifrost_allocation.intent WHERE outcome_kind IS NULL),
                (SELECT count(*) FROM bifrost_allocation.workflow_pending),
                (SELECT string_agg(pool || '=' || active_count, ',' ORDER BY pool) FROM bifrost_allocation.pool))
            """,
            "a=Completed/5,b=Completed/3 0 0 0 p1=0,p2=0,p3=0");
        return violations;
    }

    private static Guid U(int n) => Guid.Parse($"00000000-0000-0000-0000-{n:D12}");

    private static string Describe(WorkflowKernel<LanePayload, LaneSnapshot>.CrossPoolHandoffOutcome outcome) =>
        outcome.Match(static _ => "admitted", static () => "queued", static _ => "carried", static reason => "refused: " + reason, static () => "not applied");

    /// <summary>A run with a kernel lease: what a lane call names as its expected claim.</summary>
    private sealed record LeasedRun(string Scope, long Generation, int Revision, Guid WorkId, Guid LeaseId);

    private sealed record LanePayload(string Scope, int Revision);

    private sealed record LaneSnapshot(string Scope, Guid RunId);

    private sealed class PlaceCensusException(string message) : Exception(message);

    /// <summary>A host clock that is <paramref name="skew"/> ahead of the real time.</summary>
    private sealed class SkewedClock(TimeSpan skew) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => base.GetUtcNow() + skew;
    }

    private sealed class LaneTransition(
        int expectedRevision,
        string? nextNode,
        string status,
        IReadOnlyList<WorkflowKernel.KernelSideRecord>? sideRecords,
        Guid? preparedInvocation = null)
        : WorkflowKernel<LanePayload, LaneSnapshot>.Transition
    {
        internal override int ExpectedRunRevision => expectedRevision;

        internal override Guid? PreparedInvocationId => preparedInvocation;

        internal override string? NextNode => nextNode;

        internal override bool HasDispatch => nextNode is not null;

        internal override bool CanDirect => nextNode is not null;

        internal override string? DeadlineUtc => null;

        internal override string Status => status;

        internal override bool IsSettled => nextNode is null;

        internal override string StateJson => "{\"s\":2}";

        internal override string LoopsJson => "{}";

        internal override string VisitedJson => "[]";

        internal override StagedDispatchEnvelope StagedDispatch => new StagedDispatchEnvelope.ExplicitPayload("{}");

        internal override IReadOnlyList<WorkflowKernel.KernelSideRecord>? SideRecords => sideRecords;

        internal override LanePayload CreatePayload(WorkflowKernel.Run run, int revision, Guid invocationId, Guid effectId, string effectScope) =>
            new(run.Scope, revision);

        internal override AllocationRequest BuildAllocation(string tenant, WorkflowKernel.Run run, int revision, string effectScope) =>
            throw new NotSupportedException("The lane tests queue a start that is not admitted.");

        internal override LaneSnapshot Started(string tenant, WorkflowKernel.Run run, Guid runId, DateTimeOffset startedAt) =>
            new(run.Scope, runId);
    }

    /// <summary>
    /// The local places of one pool, as the embedded host keeps them. With <paramref name="releaseTwice"/> each release
    /// gives the place back two times: the broken control of the place census.
    /// </summary>
    private sealed class LanePool(int capacity, bool releaseTwice) : IKernelWorkerPool
    {
        private readonly DirectPoolSlotTracker tracker = new(capacity);
        private readonly ConcurrentDictionary<string, TaskCompletionSource<bool>> arrivals = new(StringComparer.Ordinal);
        private long completed;

        public ConcurrentDictionary<string, AllocatedWorkGrant> Grants { get; } = new(StringComparer.Ordinal);

        public int InFlight => this.tracker.InFlight;

        public int AvailableDirectSlots => this.tracker.AvailableSlots;

        public bool HasOverflowPendingWork => false;

        public long CompletedCount => Interlocked.Read(ref this.completed);

        public Task WaitForDirectSlotReleaseAsync(TimeSpan timeout, CancellationToken cancellationToken) =>
            this.tracker.WaitForReleaseAsync(timeout, cancellationToken);

        public int TryReserveDirectSlots(int requestedCount, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out object? runToken)
        {
            int reserved = this.tracker.TryReserve(requestedCount);
            runToken = reserved > 0 ? this : null;
            return reserved;
        }

        public void ReleaseReservedDirectSlots(object runToken, int count) => this.tracker.Release(count);

        public bool TryAcquireAlreadyLeasedDirectSlot([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out object? runToken)
        {
            if (this.tracker.TryReserve(1) != 1)
            {
                this.tracker.ForceAcquireOne();
            }

            runToken = this;
            return true;
        }

        public void RecordDirectCompletionTransferringSlot(object runToken) => Interlocked.Increment(ref this.completed);

        public void RecordInlineDispatcherCompletion(object? directRunToken, bool fromDispatcherWorker)
        {
            if (directRunToken is null && !fromDispatcherWorker)
            {
                return;
            }

            this.ReleaseHeldPlace();
            Interlocked.Increment(ref this.completed);
        }

        public void RecordFusedCompletions(long count) => Interlocked.Add(ref this.completed, count);

        public bool TryDispatchReservedDirectGrant(object runToken, AllocatedWorkGrant grant)
        {
            grant.DirectSingleSlotRunToken = runToken;
            string scope = ((LanePayload)grant.ResidentPayload!).Scope;
            this.Grants[scope] = grant;
            this.arrivals.GetOrAdd(scope, static _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult(true);
            return true;
        }

        public Task StartAndClaimOverflowAsync(
            IReadOnlyList<AllocationRequest> dispatches,
            WorkflowPendingLimits pendingLimits,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException("The lane tests queue a start that is not admitted.");

        /// <summary>Gives back the local place of a run that left this pool, as the host does after a park or a transfer.</summary>
        public void ReleaseHeldPlace() => this.tracker.Release(releaseTwice ? 2 : 1);

        public Task WaitForGrantAsync(string scope, CancellationToken cancellationToken) =>
            this.arrivals.GetOrAdd(scope, static _ => new(TaskCreationOptions.RunContinuationsAsynchronously)).Task.WaitAsync(cancellationToken);
    }

    /// <summary>A kernel host for the lane tests. A closed gate holds each flush before its first statement.</summary>
    private sealed class LaneKernel(NpgsqlDataSource dataSource, string pool, AllocationLimits limits, LanePool places)
        : WorkflowKernel<LanePayload, LaneSnapshot>
    {
        private readonly Lock gateLock = new();
        private TaskCompletionSource<bool>? gate;
        private TaskCompletionSource<bool> atGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int flushCount;

        private int returnCount;

        internal int ReturnCount => Volatile.Read(ref this.returnCount);

        internal bool FailConnectionReturn { get; init; }

        internal bool ReturnedFaulted { get; private set; }

        internal ConcurrentQueue<WorkflowKernel.InlineJoin> InlineJoins { get; } = new();

        internal int FlushCount => Volatile.Read(ref this.flushCount);

        /// <summary>Gets a value indicating whether the continuation lane runs in wait mode: the broken control.</summary>
        internal bool WaitForHeldRuns { get; init; }

        protected internal override bool LanesSkipHeldRuns => !this.WaitForHeldRuns;

        protected override NpgsqlDataSource DataSource => dataSource;

        protected override string DefaultPool => pool;

        protected override TimeSpan StepLeaseDuration => TimeSpan.FromMinutes(1);

        protected override int EffectiveLowDepthBypassThreshold => 4;

        protected override IKernelWorkerPool WorkerPool => places;

        protected override WorkflowPendingLimits PendingLimits => Pending;

        protected override AllocationLimits AllocationLimits => limits;

        internal void CloseGate()
        {
            lock (this.gateLock)
            {
                this.gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
                this.atGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }

        internal void OpenGate()
        {
            TaskCompletionSource<bool>? open;
            lock (this.gateLock)
            {
                open = this.gate;
                this.gate = null;
            }

            open?.TrySetResult(true);
        }

        /// <summary>Returns when a flush waits at the closed gate: the lane took its batch, and later items wait in the queue.</summary>
        internal Task WaitForFlushAtGateAsync() => this.atGate.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(30)));

        internal async Task WaitForBusyRetriesAsync(long count, CancellationToken cancellationToken)
        {
            while (this.BusyRetryCount < count)
            {
                await Task.Delay(5, cancellationToken);
            }
        }

        internal async Task WaitForIdleLanesAsync(CancellationToken cancellationToken)
        {
            while (this.QueuedLaneDepth != 0)
            {
                await Task.Delay(5, cancellationToken);
            }
        }

        internal Task<LaneSnapshot> StartAsync(string scope, CancellationToken cancellationToken) =>
            this.EnqueueNewWorkflowRunCommitAsync(
                Tenant,
                new Run(Workflow, 1, scope, "dep", "digest", 1),
                operationKey: null,
                new LaneTransition(0, "first", "Running", sideRecords: null),
                cancellationToken);

        /// <summary>Starts run <paramref name="scope"/> with its first step on the carrier <paramref name="carrier"/> (<c>start_carried_v1</c>).</summary>
        internal Task<LaneSnapshot> StartCarriedAsync(string scope, CarrierIntent carrier) =>
            this.StartCarriedRunAsync(
                Tenant,
                new Run(Workflow, 1, scope, "dep", "digest", 1),
                operationKey: null,
                new LaneTransition(0, "first", "Running", sideRecords: null, carrier.Request.InvocationId),
                carrier,
                CancellationToken.None);

        internal async Task<AllocatedWorkGrant?> HandOffAsync(LeasedRun run, IReadOnlyList<WorkflowKernel.KernelSideRecord>? sideRecords)
        {
            var (grant, lease) = Claim(run, token: null);
            FusedNextStepGrant? next = await this.EnqueueFusedStepHandoffAsync(
                grant,
                lease,
                new Run(Workflow, 1, run.Scope, "dep", "digest", run.Generation),
                new LaneTransition(run.Revision, "second", "Running", sideRecords),
                CancellationToken.None);
            return next?.NextGrant;
        }

        internal async Task<bool> FinishAsync(LeasedRun run, IReadOnlyList<WorkflowKernel.KernelSideRecord>? sideRecords)
        {
            var (grant, lease) = Claim(run, token: null);
            var transition = new LaneTransition(run.Revision, nextNode: null, "Completed", sideRecords);
            bool applied = await this.EnqueueFusedTerminalStepAsync(
                grant,
                grant,
                lease,
                new Run(Workflow, 1, run.Scope, "dep", "digest", run.Generation),
                previousResultReference: string.Empty,
                transition,
                fromDispatcherWorker: false,
                CancellationToken.None);
            if (applied && transition.CommittedJoin is { } claim)
            {
                this.InlineJoins.Enqueue(claim);
            }

            return applied;
        }

        /// <summary>Finishes a run that holds a local place: the root grant carries the place, so the finish gives it back or passes it on.</summary>
        internal Task<bool> FinishWithGrantAsync(LeasedRun run, AllocatedWorkGrant rootGrant)
        {
            var (grant, lease) = Claim(run, rootGrant.DirectSingleSlotRunToken);
            return this.EnqueueFusedTerminalStepAsync(
                grant,
                grant,
                lease,
                new Run(Workflow, 1, run.Scope, "dep", "digest", run.Generation),
                previousResultReference: string.Empty,
                new LaneTransition(run.Revision, nextNode: null, "Completed", sideRecords: null),
                fromDispatcherWorker: true,
                CancellationToken.None);
        }

        /// <summary>Hands off a step that holds a carrier lease: an intent row of invocation <paramref name="invocation"/>.</summary>
        internal async Task<AllocatedWorkGrant?> CarrierHandOffAsync(LeasedRun run, Guid invocation)
        {
            var (grant, lease) = Claim(run, token: null, invocation);
            FusedNextStepGrant? next = await this.EnqueueFusedStepHandoffAsync(
                grant,
                lease,
                new Run(Workflow, 1, run.Scope, "dep", "digest", run.Generation),
                new LaneTransition(run.Revision, "second", "Running", sideRecords: null),
                CancellationToken.None);
            return next?.NextGrant;
        }

        /// <summary>Finishes a run that holds a carrier lease: an intent row of invocation <paramref name="invocation"/>.</summary>
        internal Task<bool> CarrierFinishAsync(LeasedRun run, Guid invocation)
        {
            var (grant, lease) = Claim(run, token: null, invocation);
            return this.EnqueueFusedTerminalStepAsync(
                grant,
                grant,
                lease,
                new Run(Workflow, 1, run.Scope, "dep", "digest", run.Generation),
                previousResultReference: string.Empty,
                new LaneTransition(run.Revision, nextNode: null, "Completed", sideRecords: null),
                fromDispatcherWorker: false,
                CancellationToken.None);
        }

        internal Task<bool> ContinueAsync(string tenant, LeasedRun run, bool claimed = true) =>
            this.EnqueueContinuationCasCommitAsync(
                tenant,
                new Run(Workflow, 1, run.Scope, "dep", "digest", run.Generation),
                run.Revision,
                new LaneTransition(run.Revision, nextNode: null, "Completed", sideRecords: null),
                claimed ? run.WorkId : null,
                claimed ? run.LeaseId : null,
                CancellationToken.None);

        /// <summary>Yields the kernel lease of <paramref name="run"/> for an hour, or releases it as unused. A release gives no result, so it returns true.</summary>
        internal async Task<bool> EndLeaseEarlyAsync(LeasedRun run, bool yields)
        {
            var lease = new AllocationLease(run.WorkId, run.LeaseId, DateTimeOffset.UtcNow, "{}");
            var grant = new AllocatedWorkGrant(Tenant, Guid.CreateVersion7(), run.WorkId, DateTimeOffset.UtcNow, lease) { KernelLease = true };
            if (!yields)
            {
                await this.ReleaseUnusedKernelLeaseAsync(grant);
                return true;
            }

            return await this.TryYieldKernelLeaseAsync(
                grant, lease, new Run(Workflow, 1, run.Scope, "dep", "digest", run.Generation), DateTimeOffset.UtcNow.AddHours(1), CancellationToken.None);
        }

        /// <summary>
        /// Commits a step of <paramref name="run"/> toward <paramref name="target"/>. With <paramref name="carrierInvocation"/>
        /// the step holds a carrier lease on that intent; without it, a kernel lease.
        /// </summary>
        internal Task<CrossPoolHandoffOutcome> CrossPoolAsync(LeasedRun run, CrossPoolTarget target, Guid? carrierInvocation = null) =>
            this.CrossPoolPreparedAsync(run, target, target.Carrier?.Request.InvocationId, carrierInvocation);

        /// <summary>
        /// Commits a step of <paramref name="run"/> toward <paramref name="target"/> with a transition whose prepared
        /// invocation is <paramref name="prepared"/>: the invocation that the staged dispatch of the successor names.
        /// </summary>
        internal Task<CrossPoolHandoffOutcome> CrossPoolPreparedAsync(LeasedRun run, CrossPoolTarget target, Guid? prepared, Guid? carrierInvocation = null)
        {
            var (grant, lease) = Claim(run, token: null, carrierInvocation);
            return this.EnqueueCrossPoolHandoffAsync(
                grant,
                lease,
                new Run(Workflow, 1, run.Scope, "dep", "digest", run.Generation),
                new LaneTransition(run.Revision, "second", "Running", sideRecords: null, prepared),
                target,
                directRunToken: null,
                CancellationToken.None);
        }

        internal Task<CrossPoolHandoffOutcome> CrossPoolAsync(LeasedRun run, string targetPool, bool reserved, AllocationLimits? targetLimits = null)
        {
            var (grant, lease) = Claim(run, token: null);
            return this.EnqueueCrossPoolHandoffAsync(
                grant,
                lease,
                new Run(Workflow, 1, run.Scope, "dep", "digest", run.Generation),
                new LaneTransition(run.Revision, "second", "Running", sideRecords: null),
                new CrossPoolTarget(targetPool, Pending, targetLimits ?? Wide, reserved),
                directRunToken: null,
                CancellationToken.None);
        }

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) => string.Empty;

        protected override async ValueTask<(NpgsqlConnection Connection, bool Rented)> OpenWorkflowBatchConnectionAsync()
        {
            Task? wait;
            lock (this.gateLock)
            {
                wait = this.gate?.Task;
                if (wait is not null)
                {
                    this.atGate.TrySetResult(true);
                }
            }

            if (wait is not null)
            {
                await wait;
            }

            Interlocked.Increment(ref this.flushCount);
            return (await WorkflowConnectionScope.OpenRetainedAsync(dataSource), false);
        }

        protected override async ValueTask ReturnWorkflowBatchConnectionAsync(NpgsqlConnection connection, bool rented, bool faulted)
        {
            int attempt = Interlocked.Increment(ref this.returnCount);
            this.ReturnedFaulted = faulted;
            await connection.DisposeAsync();
            if (this.FailConnectionReturn)
            {
                throw new IOException($"Return {attempt} failed.");
            }
        }

        protected override void CacheResidentGrantPayload(Guid invocationId, LanePayload payload)
        {
        }

        protected override void RememberStart(string tenant, string workflowName, int workflowVersion, string scope, bool started)
        {
        }

        protected override void PulseAttachWaiters(string tenant, string workflowName, int workflowVersion, string scope)
        {
        }

        protected override ValueTask<LaneSnapshot?> QueryWorkflowStateAsync(
            string tenant, string workflowName, int workflowVersion, string scope, CancellationToken cancellationToken) =>
            ValueTask.FromResult<LaneSnapshot?>(new LaneSnapshot(scope, Guid.Empty));

        protected override ValueTask<LaneSnapshot?> DrainBufferedSignalsAsync(
            string tenant, string workflowName, int workflowVersion, string scope, CancellationToken cancellationToken) =>
            ValueTask.FromResult<LaneSnapshot?>(null);

        protected override LanePayload? TryHydrateQueuedStepPayload(RecoveredStep step) => new(step.Run.Scope, step.Revision);

        private static (AllocatedWorkGrant Grant, AllocationLease Lease) Claim(LeasedRun run, object? token, Guid? carrierInvocation = null)
        {
            var lease = new AllocationLease(run.WorkId, run.LeaseId, DateTimeOffset.UtcNow.AddMinutes(1), string.Empty);
            var grant = new AllocatedWorkGrant(Tenant, carrierInvocation ?? Guid.CreateVersion7(), run.WorkId, DateTimeOffset.UtcNow, lease)
            {
                KernelLease = carrierInvocation is null,
                DirectSingleSlotRunToken = token,
            };
            return (grant, lease);
        }
    }

    /// <summary>
    /// A private database with the stores and the fixture. <see cref="Lanes"/> goes through a relay that counts the
    /// exchanges of the lanes. It uses the host's pool defaults because a reply to a connection reset can arrive
    /// between fragments of one large batch and count as an extra exchange. <see cref="Direct"/> is for test setup.
    /// </summary>
    private sealed class LaneDatabase : IAsyncDisposable
    {
        private readonly string adminConnectionString;
        private readonly string name;
        private readonly DatabaseRoundTrips relay;

        private LaneDatabase(string adminConnectionString, string name, NpgsqlDataSource direct, NpgsqlDataSource lanes, DatabaseRoundTrips relay)
        {
            this.adminConnectionString = adminConnectionString;
            this.name = name;
            this.Direct = direct;
            this.Lanes = lanes;
            this.relay = relay;
        }

        public NpgsqlDataSource Direct { get; }

        public NpgsqlDataSource Lanes { get; }

        public int Exchanges => this.relay.Count;

        public static async Task<LaneDatabase> CreateAsync()
        {
            string? baseConnection = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
            if (string.IsNullOrEmpty(baseConnection))
            {
                throw new InvalidOperationException(
                    "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server. A kernel lane case that does not run is a failure.");
            }

            var (name, connectionString, _) = await PostgresTestTemplateDatabase.CreateFromTemplateAsync(
                baseConnection,
                "kernel-lane-protocol-v1",
                "bifrost_kl",
                InitializeTemplateAsync);

            NpgsqlDataSource? direct = null;
            DatabaseRoundTrips? relay = null;
            NpgsqlDataSource? lanes = null;
            LaneDatabase? database = null;
            try
            {
                direct = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
                var relayed = new NpgsqlConnectionStringBuilder(baseConnection) { Database = name, MaxPoolSize = 8, Pooling = true };
                DurableWorkflowRegistration.ApplyDefaultDataSourceSettings(relayed);
                relay = new DatabaseRoundTrips(relayed);
                lanes = BifrostNpgsqlDataSourceDefaults.CreatePooled(relayed.ConnectionString);
                database = new LaneDatabase(baseConnection, name, direct, lanes, relay);
                await using (var warmScope = await WorkflowConnectionScope.OpenAsync(lanes))
                {
                    var warm = warmScope.Connection;
                    await using var ping = new NpgsqlCommand("SELECT 1", warm);
                    await ping.ExecuteScalarAsync();
                }

                return database;
            }
            catch
            {
                if (database is not null)
                {
                    await database.DisposeAsync();
                }
                else
                {
                    await ReleasePartialLaneDatabaseAsync(baseConnection, name, direct, relay, lanes);
                }

                throw;
            }

            static async Task InitializeTemplateAsync(string templateConnection, CancellationToken ct)
            {
                await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(templateConnection, ct);
                await ProcessConnectionAsync(connectionScope);
                await using var fixtureCmd = new NpgsqlCommand(Fixture, connectionScope.Connection);
                await fixtureCmd.ExecuteNonQueryAsync(ct);
            }

            static async ValueTask ReleasePartialLaneDatabaseAsync(
                string baseConnection,
                string name,
                NpgsqlDataSource? direct,
                DatabaseRoundTrips? relay,
                NpgsqlDataSource? lanes)
            {
                if (lanes is not null)
                {
                    await lanes.DisposeAsync();
                }

                if (direct is not null)
                {
                    await direct.DisposeAsync();
                }

                if (relay is not null)
                {
                    await relay.DisposeAsync();
                }

                await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConnection);
                var admin = adminScope.Connection;
                await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(name)} WITH (FORCE)", admin);
                await drop.ExecuteNonQueryAsync();
            }

            static async ValueTask ProcessConnectionAsync(WorkflowConnectionScope connectionScope)
            {
                var connection = connectionScope.Connection;
                await using (var allocatorTransaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
                {
                    await new PostgresAllocator().InitializeAsync(allocatorTransaction, CancellationToken.None);
                    await FencedCommit.CommitOnceAsync(allocatorTransaction);
                }

                foreach (string store in new[] { "effects", "workflow" })
                {
                    await using var storeTransaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
                    await SchemaMigrator.ApplyAsync(store, SchemaMigrator.CurrentTarget(store), storeTransaction, CancellationToken.None);
                    await FencedCommit.CommitOnceAsync(storeTransaction);
                }
            }
        }

        public async Task ExecuteAsync(string sql)
        {
            await using var command = this.Direct.CreateCommand(sql);
            await command.ExecuteNonQueryAsync();
        }

        public async Task<string> TextAsync(string sql)
        {
            await using var command = this.Direct.CreateCommand(sql);
            return await command.ExecuteScalarAsync() as string ?? string.Empty;
        }

        /// <summary>
        /// Replaces the function <paramref name="function"/> of the store with a copy in which <paramref name="correct"/>
        /// reads <paramref name="broken"/>. A copy that does not change is a failure of the test.
        /// </summary>
        public async Task ReplaceInFunctionAsync(string function, string correct, string broken)
        {
            string definition = await this.TextAsync(
                $"SELECT pg_get_functiondef(p.oid) FROM pg_proc AS p WHERE p.pronamespace = 'bifrost_server'::regnamespace AND p.proname = '{function}'");
            if (!definition.Contains(correct, StringComparison.Ordinal))
            {
                throw new InvalidOperationException($"The function {function} does not hold the text that the broken control replaces.");
            }

            await this.ExecuteAsync(definition.Replace(correct, broken, StringComparison.Ordinal));
        }

        public async Task<List<LeasedRun>> ReadLeasedRunsAsync(string scopePattern)
        {
            var runs = new List<LeasedRun>();
            await using var command = this.Direct.CreateCommand("""
                SELECT scope, generation, revision, active_work_id, lease_id
                FROM bifrost_server.workflow_run
                WHERE scope LIKE $1 AND lease_id IS NOT NULL
                ORDER BY scope COLLATE "C"
                """);
            PgParamBuilder.For(command.Parameters).Text(scopePattern);
            await using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                runs.Add(new LeasedRun(reader.GetString(0), reader.GetInt64(1), reader.GetInt32(2), reader.GetGuid(3), reader.GetGuid(4)));
            }

            return runs;
        }

        /// <summary>
        /// Renews the lease of every run in an open transaction, starts <paramref name="write"/>, and commits the renewal when
        /// the write waits for it. A write that ends before it waits is a failure, because the case then proves nothing.
        /// </summary>
        public async Task<bool> RunBehindRenewalAsync(Func<Task<bool>> write)
        {
            using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
            await using var holderScope = await WorkflowConnectionScope.OpenAsync(this.Direct, timeout.Token);
            var holder = holderScope.Connection;
            await using var renewal = await holder.BeginTransactionAsync(timeout.Token);
            await using (var renew = new NpgsqlCommand(
                "UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() + interval '2 minutes'", holder, renewal))
            {
                await renew.ExecuteNonQueryAsync(timeout.Token);
            }

            Task<bool> pending = write();
            while (!await this.IsBlockingAsync(holder.ProcessID, timeout.Token))
            {
                if (pending.IsCompleted)
                {
                    throw new InvalidOperationException("The write ended before it waited for the renewal, so the case proves nothing.");
                }
            }

            await FencedCommit.CommitOnceAsync(renewal, timeout.Token);
            return await pending.WaitAsync(timeout.Token);
        }

        /// <summary>Returns true when a session waits for a lock that the session <paramref name="holderProcess"/> holds.</summary>
        public async Task<bool> IsBlockingAsync(int holderProcess, CancellationToken cancellationToken)
        {
            await using var command = this.Direct.CreateCommand(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity AS a WHERE $1 = ANY(pg_blocking_pids(a.pid)))");
            PgParamBuilder.For(command.Parameters).Int(holderProcess);
            return await command.ExecuteScalarAsync(cancellationToken) is true;
        }

        /// <summary>
        /// Compares the places of one pool in the store with the local places of the host: the active count of the pool,
        /// its slot rows, its runs with a lease and a slot, and the local count must all be <paramref name="expected"/>,
        /// and none can be negative or above <paramref name="capacity"/>.
        /// </summary>
        public async Task CensusAsync(string step, string pool, LanePool places, int expected, int capacity)
        {
            await using var command = this.Direct.CreateCommand("""
                SELECT p.active_count::integer,
                       (SELECT count(*)::integer FROM bifrost_server.workflow_slot AS s WHERE s.pool = p.pool),
                       (SELECT count(*)::integer
                        FROM bifrost_server.workflow_slot AS s
                        JOIN bifrost_server.workflow_run AS r ON r.tenant = s.tenant AND r.active_work_id = s.work_id
                        WHERE s.pool = p.pool AND r.lease_id IS NOT NULL AND r.status = 'Running')
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = $1
                """);
            PgParamBuilder.For(command.Parameters).Text(pool);
            await using var reader = await command.ExecuteReaderAsync();
            if (!await reader.ReadAsync())
            {
                throw new PlaceCensusException($"After '{step}': pool {pool} has no row.");
            }

            int active = reader.GetInt32(0);
            int slots = reader.GetInt32(1);
            int leased = reader.GetInt32(2);
            int local = places.InFlight;
            if (active != expected || slots != expected || leased != expected || local != expected || local < 0 || local > capacity || active > capacity)
            {
                throw new PlaceCensusException(
                    $"After '{step}': pool {pool} expected {expected} place(s) of {capacity}, but active count = {active}, slot rows = {slots}, leased runs = {leased}, local places = {local}.");
            }
        }

        public async ValueTask DisposeAsync()
        {
            await this.Lanes.DisposeAsync();
            await this.Direct.DisposeAsync();
            await this.relay.DisposeAsync();
            await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var admin = adminScope.Connection;
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.name)} WITH (FORCE)", admin);
            await drop.ExecuteNonQueryAsync();
        }
    }
}
