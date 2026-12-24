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
/// The cases run one at a time. Each case installs the stores in a new database and drops it at its end. When eight
/// cases did that at the same time, the test <c>ChildWaitSurvivesRestart</c> of this project failed in each full run:
/// it has a race of 10 ms against the wake delivery of its host. With one case at a time it passes.
/// </remarks>
[NotInParallel]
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
    /// The depth test of lane pacing returns while another thread holds the lock of each of the four lanes. The earlier
    /// form took three of those locks, so it waited here. Detects: a lane that holds its lock delays the pacing of the
    /// other lanes.
    /// </summary>
    [Test]
    public async Task DepthTestReadsOneCounterAndTakesNoLaneLock()
    {
        await using var unused = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1");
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
    /// gets one run-ready row. The broken control uses a store copy that counts a batch as one arm: the barrier then
    /// stays at 31 and the parent is never woken, so the same checks fail. Detects: arms that settle together are
    /// counted one by one against one snapshot, and the parent never joins (defect B-2 for forks).
    /// </summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ThirtyTwoArmsThatSettleInOneFlushJoinOnce(bool brokenStore)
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
            LATERAL bifrost_server.start_children_v1('', 't', 'flow', 1, 'p', 1, 1, kt.u(102), kt.u(103), 8::smallint, kt.u(110),
                'fork', '{"s":2}', '{}', '', 'p1', 'join', NULL,
                array_fill(NULL::uuid, ARRAY[32]), arms.idx, array_fill(NULL::text, ARRAY[32]), array_fill('flow'::text, ARRAY[32]),
                array_fill(1, ARRAY[32]), ARRAY(SELECT 'p/' || lpad(i::text, 2, '0') FROM unnest(arms.idx) AS i),
                ARRAY(SELECT kt.u(1000 + i) FROM unnest(arms.idx) AS i), array_fill('dep'::text, ARRAY[32]),
                array_fill('digest'::text, ARRAY[32]), array_fill(0::smallint, ARRAY[32]), array_fill('arm'::text, ARRAY[32]),
                array_fill('e'::text, ARRAY[32]), ARRAY(SELECT '{"arm":' || i || '}' FROM unnest(arms.idx) AS i),
                array_fill(''::text, ARRAY[32]), array_fill(''::text, ARRAY[32]),
                ARRAY(SELECT kt.u(2000 + i) FROM unnest(arms.idx) AS i), array_fill('p1'::text, ARRAY[32]), array_fill(''::text, ARRAY[32]))
            """)).IsEqualTo("1:2:32");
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
        if (brokenStore)
        {
            await Assert.That(settled).IsEqualTo("31/false 32 none 32");
        }
        else
        {
            await Assert.That(settled).IsEqualTo("0/false 32 p=6 32");
        }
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
            SELECT o_code || ':' || o_started FROM bifrost_server.start_children_v1('', 't', 'flow', 1, 'p', 1, 1, kt.u(302), kt.u(303),
                7::smallint, kt.u(320), 'call', '{"s":3}', '{}', '', 'p1', NULL, NULL,
                ARRAY[kt.u(320)], ARRAY[0], ARRAY[NULL::text], ARRAY['flow'], ARRAY[1], ARRAY['p/child'], ARRAY[kt.u(330)],
                ARRAY['dep'], ARRAY['digest'], ARRAY[0::smallint], ARRAY['first'], ARRAY['e'], ARRAY['{"c":1}'], ARRAY[''], ARRAY[''],
                ARRAY[kt.u(331)], ARRAY['p1'], ARRAY[''])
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

        await using var holder = await db.Direct.OpenConnectionAsync(timeout.Token);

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
                if (!blocked)
                {
                    await Task.Delay(10, timeout.Token);
                }
            }

            if (brokenStore)
            {
                await Assert.That(blocked).IsTrue();
                await Assert.That(freeHandOff.IsCompleted).IsFalse();
                await held.CommitAsync(timeout.Token);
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
            await held.CommitAsync(timeout.Token);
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
            await held.CommitAsync(timeout.Token);
            var crossed = await heldCrossPool.WaitAsync(timeout.Token);
            await Assert.That(Describe(crossed)).IsEqualTo("admitted");
            inSecondPool = crossed.Match<AllocatedWorkGrant?>(static next => next.NextGrant, static () => null, static () => null)!;
        }

        var second = new LaneKernel(db.Lanes, "p2", Wide, new LanePool(8, releaseTwice: false));
        await using (var held = await HoldRunAsync())
        {
            Task<bool> heldFinish = second.FinishAsync(
                new LeasedRun("a", 1, 3, inSecondPool.WorkId, inSecondPool.Lease!.LeaseId),
                sideRecords: null);
            await second.WaitForBusyRetriesAsync(1, timeout.Token);
            await Assert.That(heldFinish.IsCompleted).IsFalse();
            await held.CommitAsync(timeout.Token);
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

        await using var holder = await db.Direct.OpenConnectionAsync(timeout.Token);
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
            await hold.CommitAsync(timeout.Token);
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
        await hold.CommitAsync(timeout.Token);

        await Assert.That(await heldCommit.WaitAsync(timeout.Token)).IsTrue();
        await Assert.That(await db.TextAsync(
            "SELECT string_agg(tenant || '/' || scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
            .IsEqualTo("t/a=Completed/2,u/b=Completed/2");
        await kernel.WaitForIdleLanesAsync(timeout.Token);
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

        await using var holder = await db.Direct.OpenConnectionAsync(timeout.Token);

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
                await held.CommitAsync(timeout.Token);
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
            await held.CommitAsync(timeout.Token);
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
            await held.CommitAsync(timeout.Token);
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
    /// place twice: the census then fails. Detects: a place that leaks, and a place that two runs spend.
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
            DateTimeOffset.UtcNow.AddHours(1),
            timeout.Token);
        await Assert.That(parked).IsTrue();
        firstPlaces.ReleaseHeldPlace();
        await CensusAsync("park for a delayed retry", 0, 0);

        await Assert.That(firstPlaces.TryReserveDirectSlots(1, out _)).IsEqualTo(1);
        List<WorkflowKernel.RecoveredStep> claimed;
        await using (var connection = await db.Lanes.OpenConnectionAsync(timeout.Token))
        {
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

    private static Guid U(int n) => Guid.Parse($"00000000-0000-0000-0000-{n:D12}");

    private static string Describe(WorkflowKernel<LanePayload, LaneSnapshot>.CrossPoolHandoffOutcome outcome) =>
        outcome.Match(static _ => "admitted", static () => "queued", static () => "not applied");

    /// <summary>A run with a kernel lease: what a lane call names as its expected claim.</summary>
    private sealed record LeasedRun(string Scope, long Generation, int Revision, Guid WorkId, Guid LeaseId);

    private sealed record LanePayload(string Scope, int Revision);

    private sealed record LaneSnapshot(string Scope, Guid RunId);

    private sealed class PlaceCensusException(string message) : Exception(message);

    private sealed class LaneTransition(int expectedRevision, string? nextNode, string status, IReadOnlyList<WorkflowKernel.KernelSideRecord>? sideRecords)
        : WorkflowKernel<LanePayload, LaneSnapshot>.Transition
    {
        internal override int ExpectedRunRevision => expectedRevision;

        internal override string? NextNode => nextNode;

        internal override bool HasDispatch => nextNode is not null;

        internal override bool CanDirect => nextNode is not null;

        internal override string? DeadlineUtc => null;

        internal override string Status => status;

        internal override bool IsSettled => nextNode is null;

        internal override string StateJson => "{\"s\":2}";

        internal override string LoopsJson => "{}";

        internal override string VisitedJson => "[]";

        internal override string StagedJson => "{}";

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
            if (directRunToken is not null || fromDispatcherWorker)
            {
                this.ReleaseHeldPlace();
                Interlocked.Increment(ref this.completed);
            }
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

        internal Task<bool> FinishAsync(LeasedRun run, IReadOnlyList<WorkflowKernel.KernelSideRecord>? sideRecords)
        {
            var (grant, lease) = Claim(run, token: null);
            return this.EnqueueFusedTerminalStepAsync(
                grant,
                grant,
                lease,
                new Run(Workflow, 1, run.Scope, "dep", "digest", run.Generation),
                previousResultReference: string.Empty,
                new LaneTransition(run.Revision, nextNode: null, "Completed", sideRecords),
                fromDispatcherWorker: false,
                CancellationToken.None);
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

        internal Task<bool> ContinueAsync(string tenant, LeasedRun run) =>
            this.EnqueueContinuationCasCommitAsync(
                tenant,
                new Run(Workflow, 1, run.Scope, "dep", "digest", run.Generation),
                run.Revision,
                new LaneTransition(run.Revision, nextNode: null, "Completed", sideRecords: null),
                run.WorkId,
                run.LeaseId,
                CancellationToken.None);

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
            return (await dataSource.OpenConnectionAsync(), false);
        }

        protected override ValueTask ReturnWorkflowBatchConnectionAsync(NpgsqlConnection connection, bool rented, bool faulted) =>
            connection.DisposeAsync();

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
    /// exchanges of the lanes. <see cref="Direct"/> is for the statements of the test.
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

            string name = $"bifrost_kl_{Guid.NewGuid():N}";
            await using (var admin = new NpgsqlConnection(baseConnection))
            {
                await admin.OpenAsync();
                await using var create = new NpgsqlCommand($"CREATE DATABASE \"{name}\"", admin);
                await create.ExecuteNonQueryAsync();
            }

            NpgsqlDataSource? direct = null;
            DatabaseRoundTrips? relay = null;
            NpgsqlDataSource? lanes = null;
            LaneDatabase? database = null;
            try
            {
                direct = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(baseConnection) { Database = name }.ConnectionString);
                var relayed = new NpgsqlConnectionStringBuilder(baseConnection) { Database = name, MaxPoolSize = 8, Pooling = true };
                relay = new DatabaseRoundTrips(relayed);
                lanes = NpgsqlDataSource.Create(relayed.ConnectionString);
                database = new LaneDatabase(baseConnection, name, direct, lanes, relay);
                await using (var connection = await direct.OpenConnectionAsync())
                {
                    await using (var allocatorTransaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
                    {
                        await new PostgresAllocator().InitializeAsync(allocatorTransaction, CancellationToken.None);
                        await allocatorTransaction.CommitAsync();
                    }

                    foreach (string store in new[] { "effects", "workflow" })
                    {
                        await using var storeTransaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
                        await SchemaMigrator.ApplyAsync(store, SchemaMigrator.CurrentTarget(store), storeTransaction, CancellationToken.None);
                        await storeTransaction.CommitAsync();
                    }
                }

                await database.ExecuteAsync(Fixture);
                await using (var warm = await lanes.OpenConnectionAsync())
                {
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

                    await using var admin = new NpgsqlConnection(baseConnection);
                    await admin.OpenAsync();
                    await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)", admin);
                    await drop.ExecuteNonQueryAsync();
                }

                throw;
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
            command.Parameters.AddWithValue(scopePattern);
            await using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                runs.Add(new LeasedRun(reader.GetString(0), reader.GetInt64(1), reader.GetInt32(2), reader.GetGuid(3), reader.GetGuid(4)));
            }

            return runs;
        }

        /// <summary>Returns true when a session waits for a lock that the session <paramref name="holderProcess"/> holds.</summary>
        public async Task<bool> IsBlockingAsync(int holderProcess, CancellationToken cancellationToken)
        {
            await using var command = this.Direct.CreateCommand(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity AS a WHERE $1 = ANY(pg_blocking_pids(a.pid)))");
            command.Parameters.AddWithValue(holderProcess);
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
            command.Parameters.AddWithValue(pool);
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
            await using var admin = new NpgsqlConnection(this.adminConnectionString);
            await admin.OpenAsync();
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{this.name}\" WITH (FORCE)", admin);
            await drop.ExecuteNonQueryAsync();
        }
    }
}
