// =============================================================================
// <copyright file="WorkflowKernelWaitInputTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;
using static Bifrost.Durable.Workflow.Kernel.WorkflowKernel;

namespace Bifrost.Durable.Tests;

/// <summary>
/// PostgreSQL tests of the wait protocol of the kernel (DR-7): <see cref="WorkflowKernel.RegisterWaitAsync"/>,
/// <see cref="WorkflowKernel.ApplyWaitInputsAsync"/> and <see cref="WorkflowKernel.DeliverSignalAsync"/>.
/// </summary>
/// <remarks>
/// Each test installs the stores in a private database and calls the typed commands of the kernel. The exchange counts
/// come from the driver, which logs each command that it sends, and not from the kernel. A test that needs another
/// session to move first waits until PostgreSQL shows the lock wait, and never for a fixed time.
/// </remarks>
[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class WorkflowKernelWaitInputTests
{
    /// <summary>
    /// The helpers of a test database. <c>kt.u</c> makes a fixed id. <c>kt.start</c> starts run <c>flow@1</c> of tenant
    /// <c>t</c> with run id <c>u(n)</c>, invocation <c>u(n+1)</c>, work <c>u(n+2)</c> and lease <c>u(n+3)</c>.
    /// <c>kt.park</c> parks that run with the function that the hosts use today: kind 1 is a retry delay and kind 2 is a
    /// sleep with no timer visit. <c>kt.apply_wait_inputs_reversed</c> is a broken copy of the apply function: in wait mode
    /// it locks its runs in the reverse key order.
    /// </summary>
    private const string Fixture = """
        CREATE SCHEMA kt;
        INSERT INTO bifrost_allocation.pool (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy)
        VALUES ('p1', 400, 400, 'fifo:1');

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
                'p1', 400, 400, 200, 200, interval '1 minute', 1, false, '', NULL, 'fifo:1', true, true) $$;

        CREATE FUNCTION kt.park(p_scope text, p_n integer, p_kind smallint, p_node text) RETURNS text LANGUAGE sql AS $$
            SELECT count(*)::text FROM bifrost_server.park_timed_wait_v1(
                ARRAY[0], ARRAY['p1'], ARRAY[p_kind], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[p_scope], ARRAY[1]::bigint[], ARRAY[1],
                ARRAY[kt.u(p_n + 2)], ARRAY[kt.u(p_n + 3)], ARRAY[kt.u(p_n + 1)], ARRAY[NULL::timestamptz], ARRAY[p_node], ARRAY[''],
                ARRAY['{}'], ARRAY['{}'], ARRAY[''], false, ARRAY[interval '1 hour']) $$;

        DO $do$
        DECLARE
            v_real text := pg_get_functiondef('bifrost_server.apply_wait_inputs_v1'::regproc);
            v_broken text;
        BEGIN
            v_broken := replace(v_real, 'ORDER BY 1, 2, 3, 4', 'ORDER BY 1 DESC, 2 DESC, 3 DESC, 4 DESC');
            IF v_broken = v_real THEN
                RAISE EXCEPTION 'The broken copy has the lock order of the real function, so the control proves nothing.';
            END IF;

            EXECUTE replace(v_broken, 'FUNCTION bifrost_server.apply_wait_inputs_v1(', 'FUNCTION kt.apply_wait_inputs_reversed(');
        END
        $do$;
        """;

    private const string QueueRow = """
        SELECT COALESCE((
            SELECT queue_kind || '/' || pool || '/' || invocation_id || '/' || COALESCE(not_before::text, 'now') || '/' || xmin || '/' || ctid
            FROM bifrost_server.workflow_queue WHERE scope = $1), 'none')
        """;

    private static readonly SignalFingerprint Sha = SignalFingerprint.From("sha-1");

    /// <summary>
    /// A batch of 128 items is one exchange. A payload with a <c>\u0000</c> escape, a stale proposal, a duplicate
    /// decision, a conflicting decision and a decision with no grant get their own results, and the other 123 items
    /// commit.
    /// </summary>
    [Test]
    public async Task BatchOf128CommitsTheOther123ItemsInOneExchange()
    {
        await using var bench = await Bench.CreateAsync();
        var inputs = new List<WaitInput>(128);
        var good = new List<string>(123);
        for (int index = 0; index < 123; index++)
        {
            RunIds run = await bench.StartAsync($"good-{index:D3}");
            VisitId visit = await bench.RegisterApprovalAsync(run);
            inputs.Add(WaitInput.Approval(run.Key, visit, DecisionId.From(U(900_000 + index)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)));
            good.Add(run.Key.Scope);
        }

        RunIds nul = await bench.StartAsync("nul");
        await bench.RegisterSignalWaitAsync(nul, "go");
        RunIds stale = await bench.StartAsync("stale");
        VisitId staleVisit = await bench.RegisterApprovalAsync(stale);
        RunIds duplicate = await bench.StartAsync("duplicate");
        VisitId duplicateVisit = await bench.RegisterApprovalAsync(duplicate);
        RunIds conflict = await bench.StartAsync("conflict");
        VisitId conflictVisit = await bench.RegisterApprovalAsync(conflict);
        RunIds forbidden = await bench.StartAsync("forbidden");
        VisitId forbiddenVisit = await bench.RegisterApprovalAsync(forbidden, requiredGrant: "ops");
        var decided = await bench.Kernel.ApplyWaitInputsAsync(
            [
                WaitInput.Approval(duplicate.Key, duplicateVisit, DecisionId.From(U(800_001)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)),
                WaitInput.Approval(conflict.Key, conflictVisit, DecisionId.From(U(800_002)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)),
            ],
            new WaitInputBatchOptions(),
            CancellationToken.None);
        await Assert.That(Codes(decided)).IsEqualTo("Applied,Applied");

        inputs.Insert(7, WaitInput.Signal(nul.Key, SignalDeliveryId.From("bad"), "go", "{\"v\":\"\\u0000\"}", Sha, expectedGeneration: null).WithProposal(Finish(2)));
        inputs.Insert(31, WaitInput.Approval(stale.Key, staleVisit, DecisionId.From(U(800_003)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(1)));
        inputs.Insert(64, WaitInput.Approval(duplicate.Key, duplicateVisit, DecisionId.From(U(800_001)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)));
        inputs.Insert(99, WaitInput.Approval(conflict.Key, conflictVisit, DecisionId.From(U(800_004)), ApprovalOutcome.Rejected, "bob", expectedGeneration: null, proposal: Finish(2)));
        inputs.Insert(127, WaitInput.Approval(forbidden.Key, forbiddenVisit, DecisionId.From(U(800_005)), ApprovalOutcome.Approved, "eve", expectedGeneration: null, proposal: Finish(2)));
        await Assert.That(inputs.Count).IsEqualTo(128);

        long before = bench.Exchanges.Exchanges;
        var results = await bench.Kernel.ApplyWaitInputsAsync(inputs, new WaitInputBatchOptions(), CancellationToken.None);
        long exchanges = bench.Exchanges.Exchanges - before;

        await Assert.That(exchanges).IsEqualTo(1);
        await Assert.That(results[7].Code).IsEqualTo(WaitInputCode.Invalid);
        await Assert.That(results[31].Code).IsEqualTo(WaitInputCode.Stale);
        await Assert.That(results[64].Code).IsEqualTo(WaitInputCode.Duplicate);
        await Assert.That(results[99].Code).IsEqualTo(WaitInputCode.Conflict);
        await Assert.That(results[127].Code).IsEqualTo(WaitInputCode.Forbidden);
        await Assert.That(results.Count(result => result.Code == WaitInputCode.Applied)).IsEqualTo(123);
        await Assert.That(await bench.TextAsync(
            "SELECT count(*)::text FROM bifrost_server.workflow_run WHERE scope = ANY($1) AND status = 'Succeeded' AND revision = 3", (object)good.ToArray()))
            .IsEqualTo("123");
        await Assert.That(await bench.TextAsync("""
            SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run
            WHERE scope IN ('nul', 'stale', 'duplicate', 'conflict', 'forbidden')
            """)).IsEqualTo("conflict=Succeeded/3,duplicate=Succeeded/3,forbidden=Waiting/2,nul=Waiting/2,stale=Waiting/2");
        await Assert.That(await bench.TextAsync("SELECT count(*)::text FROM bifrost_server.workflow_signal")).IsEqualTo("0");
        await Assert.That(await bench.TextAsync(
            "SELECT string_agg(status, ',' ORDER BY status) FROM bifrost_server.workflow_approval WHERE scope IN ('stale', 'forbidden')"))
            .IsEqualTo("Pending,Pending");
    }

    /// <summary>
    /// The kernel does not send an item that PostgreSQL cannot read as text, and it sends the items of a failed call one
    /// at a time. The item that fails alone is <c>Invalid</c>, and the other items commit.
    /// </summary>
    [Test]
    public async Task ItemThatFailsTheCallIsInvalidAndTheOtherItemsCommit()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds first = await bench.StartAsync("first");
        VisitId firstVisit = await bench.RegisterApprovalAsync(first);
        RunIds second = await bench.StartAsync("second");
        VisitId secondVisit = await bench.RegisterApprovalAsync(second);
        RunIds third = await bench.StartAsync("third");
        VisitId thirdVisit = await bench.RegisterApprovalAsync(third);
        RunIds fourth = await bench.StartAsync("fourth");
        await bench.RegisterSignalWaitAsync(fourth, "go");
        var loneSurrogate = new DecisionFailure(DecisionInputKind.Approval, "limit", "approve", "decision", "{\"v\":\"\\ud800\"}");
        var nulEscape = new DecisionFailure(DecisionInputKind.Approval, "limit", "approve", "decision", "{\"v\":\"\\u0000\"}");

        long before = bench.Exchanges.Exchanges;
        var results = await bench.Kernel.ApplyWaitInputsAsync(
            [
                WaitInput.Approval(first.Key, firstVisit, DecisionId.From(U(800_001)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)),
                WaitInput.Approval(second.Key, secondVisit, DecisionId.From(U(800_002)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Review(2, loneSurrogate)),
                WaitInput.Approval(third.Key, thirdVisit, DecisionId.From(U(800_003)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)),
                WaitInput.Signal(fourth.Key, SignalDeliveryId.From("raw-nul"), "go", "{\"v\":\"a\0b\"}", Sha, expectedGeneration: null),
                WaitInput.Approval(second.Key, secondVisit, DecisionId.From(U(800_004)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Review(2, nulEscape)),
            ],
            new WaitInputBatchOptions(),
            CancellationToken.None);
        long exchanges = bench.Exchanges.Exchanges - before;

        await Assert.That(Codes(results)).IsEqualTo("Applied,Invalid,Applied,Invalid,Invalid");
        await Assert.That(exchanges).IsEqualTo(4);
        await Assert.That(await bench.TextAsync(
            "SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
            .IsEqualTo("first=Succeeded/3,fourth=Waiting/2,second=Waiting/2,third=Succeeded/3");
        await Assert.That(await bench.TextAsync("SELECT status FROM bifrost_server.workflow_approval WHERE scope = 'second'")).IsEqualTo("Pending");
        await Assert.That(await bench.TextAsync(
            "SELECT (SELECT count(*) FROM bifrost_server.workflow_signal) || '/' || (SELECT count(*) FROM bifrost_server.workflow_decision_failure)"))
            .IsEqualTo("0/0");
    }

    /// <summary>
    /// Two calls in wait mode that name the same runs in crossed order do not deadlock: each takes its generation rows
    /// and then its runs in one key order. The control runs the same schedule with a copy of the function that locks in
    /// the reverse order, and PostgreSQL ends one of its sessions with a deadlock.
    /// </summary>
    /// <param name="brokenLockOrder">True for the control with the broken copy.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CrossedGenerationScopesDoNotDeadlock(bool brokenLockOrder)
    {
        await using var bench = await Bench.CreateAsync();
        RunIds low = await bench.StartAsync("scope-a");
        VisitId lowVisit = await bench.RegisterApprovalAsync(low);
        RunIds high = await bench.StartAsync("scope-b");
        VisitId highVisit = await bench.RegisterApprovalAsync(high);
        await using var holdLow = await bench.HoldAsync("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'scope-a' FOR NO KEY UPDATE");
        await using var holdHigh = await bench.HoldAsync("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'scope-b' FOR NO KEY UPDATE");
        await using var sourceA = bench.NewSource("waiter-a");
        await using var sourceB = bench.NewSource("waiter-b");
        var wait = new WaitInputBatchOptions { WaitForLock = true };
        using var deadline = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));

        async Task<string> Call(NpgsqlDataSource source, RunIds firstRun, VisitId firstVisit, RunIds secondRun, VisitId secondVisit, int decision, bool reversed)
        {
            try
            {
                return brokenLockOrder
                    ? await CrossedSqlAsync(
                        source, reversed ? PgIdentifier.Qualify("kt", "apply_wait_inputs_reversed") : PgIdentifier.Qualify("bifrost_server", "apply_wait_inputs_v1"), firstRun, firstVisit, secondRun, secondVisit, decision, deadline.Token)
                    : await CrossedKernelAsync(new ProbeKernel(source), firstRun, firstVisit, secondRun, secondVisit, decision, wait, deadline.Token);
            }
            catch (PostgresException exception)
            {
                return exception.SqlState;
            }
        }

        Task<string> callA = Call(sourceA, high, highVisit, low, lowVisit, 700_000, reversed: true);
        await bench.WaitUntilAsync("waiter-a", blockers => blockers.Length > 0, callA, deadline.Token);
        Task<string> callB = Call(sourceB, low, lowVisit, high, highVisit, 710_000, reversed: false);
        await bench.WaitUntilAsync("waiter-b", blockers => blockers.Length > 0, callB, deadline.Token);

        await FencedCommit.CommitOnceAsync(holdLow.Transaction, deadline.Token);
        await bench.WaitUntilAsync("waiter-a", blockers => blockers.Contains(holdHigh.ProcessId), callA, deadline.Token);
        await bench.WaitUntilAsync("waiter-b", blockers => blockers.Length > 0 && !blockers.Contains(holdLow.ProcessId), callB, deadline.Token);
        await FencedCommit.CommitOnceAsync(holdHigh.Transaction, deadline.Token);

        string[] outcomes = [await callA, await callB];
        if (brokenLockOrder)
        {
            await Assert.That(outcomes.Count(outcome => outcome == "40P01")).IsEqualTo(1);
            return;
        }

        await Assert.That(string.Join('|', outcomes.Order(StringComparer.Ordinal))).IsEqualTo("Applied,Applied|Duplicate,Duplicate");
        await Assert.That(await bench.TextAsync(
            "SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
            .IsEqualTo("scope-a=Succeeded/3,scope-b=Succeeded/3");
    }

    /// <summary>
    /// A decision that is saved while the run still waits is applied after the deadline of the approval: the call names
    /// the saved decision id, and the function skips the deadline test. The timeout does not replace the saved decision.
    /// A decision that is not saved gets <c>Expired</c> at the same time, so the deadline is really past.
    /// </summary>
    [Test]
    public async Task SavedDecisionIsAppliedAfterItsDeadline()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds saved = await bench.StartAsync("saved");
        VisitId savedVisit = await bench.RegisterApprovalAsync(saved, timeout: TimeSpan.FromMilliseconds(600));
        RunIds open = await bench.StartAsync("open");
        VisitId openVisit = await bench.RegisterApprovalAsync(open, timeout: TimeSpan.FromMilliseconds(600));
        await bench.ExecuteAsync(
            "UPDATE bifrost_server.workflow_approval SET status = 'Approved', decision_id = $1, actor = 'amy', decided_at = clock_timestamp() WHERE approval_id = $2",
            U(800_001),
            savedVisit.Value);
        await bench.WaitForDatabaseTimeAsync("SELECT clock_timestamp() > max(timeout_at) FROM bifrost_server.workflow_approval");

        var results = await bench.Kernel.ApplyWaitInputsAsync(
            [
                WaitInput.Timer(saved.Key, TimerInput.ApprovalTimeout, savedVisit, wakeToken: null, proposal: Finish(2)),
                WaitInput.Approval(saved.Key, savedVisit, DecisionId.From(U(800_009)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)),
                WaitInput.Approval(open.Key, openVisit, DecisionId.From(U(800_002)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)),
            ],
            new WaitInputBatchOptions(),
            CancellationToken.None);

        await Assert.That(Codes(results)).IsEqualTo("DecidedNotAdvanced,DecidedNotAdvanced,Expired");
        WaitSavedDecision decision = SavedOf(results[0]);
        await Assert.That(decision.Outcome).IsEqualTo("Approved");
        await Assert.That(decision.Decision).IsEqualTo(DecisionId.From(U(800_001)));
        await Assert.That(decision.Actor).IsEqualTo("amy");
        await Assert.That(decision.Snapshot.StateJson).IsEqualTo("{\"s\":2}");
        await Assert.That(await bench.TextAsync("SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
            .IsEqualTo("open=Waiting/2,saved=Waiting/2");

        var applied = await bench.Kernel.ApplyWaitInputsAsync(
            [WaitInput.Approval(saved.Key, savedVisit, decision.Decision!.Value, ApprovalOutcome.Approved, decision.Actor, expectedGeneration: null, proposal: Finish(decision.Snapshot.Revision.Value))],
            new WaitInputBatchOptions(),
            CancellationToken.None);

        await Assert.That(Codes(applied)).IsEqualTo("Applied");
        await Assert.That(AppliedOf(applied[0]).Now).IsGreaterThan(results[0].Facts.VisitDeadline!.Value);
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'saved')
                || ' ' || (SELECT status || '/' || (decision_id = $1) FROM bifrost_server.workflow_approval WHERE scope = 'saved')
            """, U(800_001))).IsEqualTo("Succeeded/3 Approved/true");
    }

    /// <summary>
    /// A signal that is buffered during a retry delay or a sleep leaves the queue row of the run as it is, because that
    /// row owns its wake time. The delivery is one exchange, and the host makes no decision.
    /// </summary>
    /// <param name="wait">The wait of the run: a retry delay, a sleep with a timer visit, or a sleep that the present hosts park with no visit.</param>
    [Test]
    [Arguments("retry")]
    [Arguments("sleep")]
    [Arguments("sleep with no visit")]
    public async Task SignalBufferedDuringARetryOrASleepLeavesTheQueueRowUnchanged(string wait)
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        short kind = wait == "retry" ? QueueKindRetryBackoff : QueueKindSleepWake;
        if (wait == "sleep")
        {
            WaitRegistrationResult registered = await bench.Kernel.RegisterWaitAsync(
                bench.Registration(run, WaitTarget.Sleep(VisitId.From(U(run.N + 5)), WaitDeadline.After(TimeSpan.FromHours(1))), "nap"),
                CancellationToken.None);
            await Assert.That(registered.Code).IsEqualTo(WaitInputCode.Applied);
        }
        else
        {
            await Assert.That(await bench.TextAsync("SELECT kt.park('x', $1, $2, $3)", run.N, kind, wait == "retry" ? string.Empty : "nap"))
                .IsEqualTo("1");
        }

        string before = await bench.TextAsync(QueueRow, "x");
        await Assert.That(before).StartsWith($"{kind}/p1/");

        long exchangesBefore = bench.Exchanges.Exchanges;
        WaitInputResult result = await bench.Kernel.DeliverSignalAsync(
            WaitInput.Signal(run.Key, SignalDeliveryId.From("sig"), "go", "{\"k\":1}", Sha, expectedGeneration: null),
            static (_, _) => throw new InvalidOperationException("A run that does not wait for the signal needs no decision."),
            new WaitInputBatchOptions(),
            CancellationToken.None);

        await Assert.That(result.Code).IsEqualTo(WaitInputCode.Buffered);
        await Assert.That(bench.Exchanges.Exchanges - exchangesBefore).IsEqualTo(1);
        await Assert.That(await bench.TextAsync(QueueRow, "x")).IsEqualTo(before);
        await Assert.That(await bench.TextAsync("SELECT deduplication_id || '/' || consumed FROM bifrost_server.workflow_signal")).IsEqualTo("sig/false");
    }

    /// <summary>
    /// A decision that fails for a deterministic reason keeps its input: the signal stays buffered, the approval
    /// decision stays saved, the run goes to review with its evidence, and a later signal is still buffered.
    /// </summary>
    [Test]
    public async Task DecisionFailureKeepsItsInput()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds signalled = await bench.StartAsync("signalled");
        await bench.RegisterSignalWaitAsync(signalled, "go");
        RunIds approved = await bench.StartAsync("approved");
        VisitId approval = await bench.RegisterApprovalAsync(approved);
        var options = new WaitInputBatchOptions();

        WaitInputResult signal = await bench.Kernel.DeliverSignalAsync(
            WaitInput.Signal(signalled.Key, SignalDeliveryId.From("kept"), "go", "{\"k\":1}", Sha, expectedGeneration: null, actor: "amy"),
            static (snapshot, _) => ValueTask.FromResult(new WaitProposal(
                snapshot.Revision,
                WaitSuccessor.Review(new DecisionFailure(DecisionInputKind.Signal, "node limit", "wait", "kept", "{\"nodes\":16385}")),
                snapshot.StateJson!)),
            options,
            CancellationToken.None);
        var decision = await bench.Kernel.ApplyWaitInputsAsync(
            [
                WaitInput.Approval(
                    approved.Key,
                    approval,
                    DecisionId.From(U(800_001)),
                    ApprovalOutcome.Rejected,
                    "bob",
                    expectedGeneration: null,
                    proposal: Review(2, new DecisionFailure(DecisionInputKind.Approval, "overflow", "approve", U(800_001).ToString("D")))),
            ],
            options,
            CancellationToken.None);

        await Assert.That(signal.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(Codes(decision)).IsEqualTo("Applied");
        await Assert.That(await bench.TextAsync(
            "SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
            .IsEqualTo("approved=ReviewRequired/3,signalled=ReviewRequired/3");
        await Assert.That(await bench.TextAsync(
            "SELECT deduplication_id || '/' || consumed || '/' || (payload::jsonb->>'k') || '/' || actor FROM bifrost_server.workflow_signal"))
            .IsEqualTo("kept/false/1/amy");
        await Assert.That(await bench.TextAsync(
            "SELECT status || '/' || (decision_id = $1) || '/' || actor FROM bifrost_server.workflow_approval", U(800_001)))
            .IsEqualTo("Rejected/true/bob");
        await Assert.That(await bench.TextAsync("""
            SELECT string_agg(scope || ':' || reason || '/' || node_key || '/' || input_kind || '/' || input_id || '/' || program_digest
                || '/' || COALESCE(evidence->>'nodes', '-'), ',' ORDER BY scope)
            FROM bifrost_server.workflow_decision_failure
            """)).IsEqualTo($"approved:overflow/approve/1/{U(800_001):D}/digest/-,signalled:node limit/wait/2/kept/digest/16385");
        await Assert.That(await bench.TextAsync("SELECT count(*)::text FROM bifrost_server.workflow_queue")).IsEqualTo("0");

        WaitInputResult later = await bench.Kernel.DeliverSignalAsync(
            WaitInput.Signal(signalled.Key, SignalDeliveryId.From("in-review"), "go", "{\"k\":2}", Sha, expectedGeneration: null),
            static (_, _) => throw new InvalidOperationException("A run in review decides nothing."),
            options,
            CancellationToken.None);
        await Assert.That(later.Code).IsEqualTo(WaitInputCode.Buffered);
        await Assert.That(await bench.TextAsync(
            "SELECT string_agg(deduplication_id || '=' || consumed, ',' ORDER BY deduplication_id) FROM bifrost_server.workflow_signal"))
            .IsEqualTo("in-review=false,kept=false");
    }

    /// <summary>
    /// A successor with a reserved slot gets its lease in the commit of the input. The controls give a queue row and no
    /// lease: one has no reserved slot, and one has a pool with no room.
    /// </summary>
    /// <param name="reserved">True when the host reserved a slot.</param>
    /// <param name="room">The active limit of the pool that the call names.</param>
    /// <param name="admitted">True when the function must grant the lease.</param>
    /// <param name="signal">Use a late signal when true or an approval when false.</param>
    [Test]
    [Arguments(true, 200, true, false)]
    [Arguments(false, 200, false, false)]
    [Arguments(true, 1, false, false)]
    [Arguments(true, 200, true, true)]
    [Arguments(false, 200, false, true)]
    [Arguments(true, 1, false, true)]
    public async Task ReservedSlotGivesTheSuccessorItsLeaseInTheSameCommit(bool reserved, int room, bool admitted, bool signal)
    {
        await using var bench = await Bench.CreateAsync();
        await bench.StartAsync("busy");
        RunIds run = await bench.StartAsync("x");
        VisitId visit = signal ? await bench.RegisterSignalWaitAsync(run, "go") : await bench.RegisterApprovalAsync(run);
        var slot = new StepLeaseClaim(WorkId.From(U(run.N + 7)), LeaseId.From(U(run.N + 8)));
        var options = new WaitInputBatchOptions
        {
            PendingLimits = new WorkflowPendingLimits { Pool = 400, PerTenant = 400 },
            AllocationLimits = new AllocationLimits { Pool = room, PerTenant = room, FirstInFirstOut = true },
        };
        var proposal = new WaitProposal(
            RunRevision.From(2),
            WaitSuccessor.Dispatch("work", InvocationId.From(U(run.N + 6)), effectScope: "eff-2", reservedSlot: reserved ? slot : null),
            "{\"s\":3}");

        var input = signal
            ? WaitInput.Signal(run.Key, SignalDeliveryId.From("late"), "go", "{}", Sha, expectedGeneration: null).WithProposal(proposal)
            : WaitInput.Approval(run.Key, visit, DecisionId.From(U(800_001)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: proposal);
        long before = bench.Exchanges.Exchanges;
        var results = await bench.Kernel.ApplyWaitInputsAsync([input], options, CancellationToken.None);
        await Assert.That(bench.Exchanges.Exchanges - before).IsEqualTo(1);
        var replay = await bench.Kernel.ApplyWaitInputsAsync([input], options, CancellationToken.None);
        await Assert.That(replay.Single().Code).IsEqualTo(WaitInputCode.Duplicate);

        WaitApplied applied = AppliedOf(results[0]);
        await Assert.That(applied.Lease is not null).IsEqualTo(admitted);
        string facts = await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision || '/' || current_node || '/' || COALESCE(active_work_id::text, '-') || '/' || COALESCE(lease_id::text, '-')
                        || '/' || COALESCE((lease_expires_at = updated_at + interval '1 minute')::text, '-') || '/' || xmin
                    FROM bifrost_server.workflow_run WHERE scope = 'x')
                || ' slot=' || COALESCE((SELECT work_id || '/' || invocation_id || '/' || pool || '/' || xmin FROM bifrost_server.workflow_slot WHERE scope = 'x'), '-')
                || ' queue=' || COALESCE((SELECT queue_kind::text FROM bifrost_server.workflow_queue WHERE scope = 'x'), '-')
                || ' active=' || (SELECT active_count FROM bifrost_allocation.pool WHERE pool = 'p1')
            """);
        string commit = await bench.TextAsync("SELECT xmin::text FROM bifrost_server.workflow_run WHERE scope = 'x'");
        if (admitted)
        {
            await Assert.That(applied.Lease!.Claim).IsEqualTo(slot);
            await Assert.That(applied.Lease.TakenAt).IsEqualTo(applied.Now);
            await Assert.That(applied.Lease.ExpiresAt).IsEqualTo(applied.Now + TimeSpan.FromMinutes(1));
            await Assert.That(facts).IsEqualTo(
                $"Running/3/work/{slot.Work.Value:D}/{slot.Lease.Value:D}/true/{commit} slot={slot.Work.Value:D}/{U(run.N + 6):D}/p1/{commit} queue=- active=2");
        }
        else
        {
            await Assert.That(facts).IsEqualTo($"Running/3/work/-/-/-/{commit} slot=- queue=3 active=1");
        }
    }

    /// <summary>
    /// A run row or a generation row that another session holds gives <c>Busy</c> for its item only. The other item of
    /// the call commits, and the same items apply after the release with no new read and no new decision.
    /// </summary>
    [Test]
    public async Task LockedRunOrGenerationRowGivesBusyForThatItemOnly()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds heldRun = await bench.StartAsync("held-run");
        VisitId heldRunVisit = await bench.RegisterApprovalAsync(heldRun);
        RunIds heldGeneration = await bench.StartAsync("held-generation");
        VisitId heldGenerationVisit = await bench.RegisterApprovalAsync(heldGeneration);
        RunIds free = await bench.StartAsync("free");
        VisitId freeVisit = await bench.RegisterApprovalAsync(free);
        WaitInput[] inputs =
        [
            WaitInput.Approval(heldRun.Key, heldRunVisit, DecisionId.From(U(800_001)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)),
            WaitInput.Approval(heldGeneration.Key, heldGenerationVisit, DecisionId.From(U(800_002)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)),
            WaitInput.Approval(free.Key, freeVisit, DecisionId.From(U(800_003)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)),
            WaitInput.Signal(heldRun.Key, SignalDeliveryId.From("sig"), "go", "{}", Sha, expectedGeneration: null),
        ];

        await using (await bench.HoldAsync("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'held-run' FOR NO KEY UPDATE"))
        await using (await bench.HoldAsync(
            "SELECT 1 FROM bifrost_allocation.generation WHERE tenant = 't' AND scope = 'wf:flow@1:held-generation' FOR UPDATE"))
        {
            var busy = await bench.Kernel.ApplyWaitInputsAsync(inputs, new WaitInputBatchOptions(), CancellationToken.None);

            await Assert.That(Codes(busy)).IsEqualTo("Busy,Busy,Applied,Busy");
            await Assert.That(await bench.TextAsync(
                "SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
                .IsEqualTo("free=Succeeded/3,held-generation=Waiting/2,held-run=Waiting/2");
            await Assert.That(await bench.TextAsync(
                "SELECT (SELECT count(*) FROM bifrost_server.workflow_signal) || '/' || (SELECT count(*) FROM bifrost_server.workflow_approval WHERE status <> 'Pending')"))
                .IsEqualTo("0/1");
        }

        var again = await bench.Kernel.ApplyWaitInputsAsync(inputs, new WaitInputBatchOptions(), CancellationToken.None);

        await Assert.That(Codes(again)).IsEqualTo("Applied,Applied,Duplicate,Terminal");
        await Assert.That(await bench.TextAsync(
            "SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run"))
            .IsEqualTo("free=Succeeded/3,held-generation=Succeeded/3,held-run=Succeeded/3");
    }

    /// <summary>
    /// After three lost races the kernel asks the function to store the signal, and the function stores it with its
    /// run-ready wake in one commit. The delivery took one read, three proposals and one store.
    /// </summary>
    [Test]
    public async Task SignalIsStoredWithItsWakeInOneCommitAfterThreeLostRaces()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        await bench.RegisterSignalWaitAsync(run, "go");
        await using var otherSource = bench.NewSource("other-host");
        var other = new ProbeKernel(otherSource);
        int decisions = 0;

        async ValueTask<WaitProposal> LoseTheRaceAsync(WaitSnapshot snapshot, CancellationToken cancellationToken)
        {
            int race = ++decisions;
            var winner = await other.ApplyWaitInputsAsync(
                [
                    WaitInput.Signal(run.Key, SignalDeliveryId.From($"winner-{race}"), "go", "{}", Sha, expectedGeneration: null).WithProposal(new WaitProposal(
                        snapshot.Revision,
                        WaitSuccessor.WaitAt("wait", WaitTarget.Signal(VisitId.From(U(run.N + 20 + race)), "go", wakeToken: null)),
                        "{\"s\":2}")),
                ],
                new WaitInputBatchOptions(),
                cancellationToken);
            await Assert.That(Codes(winner)).IsEqualTo("Applied");
            return new WaitProposal(snapshot.Revision, WaitSuccessor.Finish(RunEnd.Completed), "{\"s\":9}");
        }

        long before = bench.Exchanges.Exchanges;
        WaitInputResult result = await bench.Kernel.DeliverSignalAsync(
            WaitInput.Signal(run.Key, SignalDeliveryId.From("late"), "go", "{\"k\":1}", Sha, expectedGeneration: null),
            LoseTheRaceAsync,
            new WaitInputBatchOptions(),
            CancellationToken.None);

        await Assert.That(result.Code).IsEqualTo(WaitInputCode.Buffered);
        await Assert.That(decisions).IsEqualTo(SignalLostRaceLimit);
        await Assert.That(bench.Exchanges.Exchanges - before).IsEqualTo(5);
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'x')
                || ' ' || (SELECT consumed::text FROM bifrost_server.workflow_signal WHERE deduplication_id = 'late')
                || ' ' || (SELECT queue_kind || '/' || (not_before <= clock_timestamp()) || '/' || (invocation_id = $1) FROM bifrost_server.workflow_queue WHERE scope = 'x')
                || ' ' || ((SELECT xmin::text FROM bifrost_server.workflow_signal WHERE deduplication_id = 'late')
                           = (SELECT xmin::text FROM bifrost_server.workflow_queue WHERE scope = 'x'))
            """, U(run.N + 23))).IsEqualTo("Waiting/5 false 6/true/true true");
        await using var reader = bench.NewSource("cold-after-buffer");
        await Assert.That(await WorkflowWakePlan.ReadAsync(ColdScope(reader), null, default)).IsTypeOf<WorkflowWakePlan.Ready>();
        await Assert.That(await bench.TextAsync("""
            SELECT string_agg(o_queue_kind || ':' || o_scope || ':' || o_revision, ',')
            FROM bifrost_server.claim_due_waits_v2('p1', interval '30 seconds', 10, false, '', ARRAY[]::uuid[], ARRAY[]::uuid[])
            WHERE NOT o_is_horizon
            """)).IsEqualTo("6:x:5");
    }

    /// <summary>
    /// A proposal that loses the race to a transition that leaves the signal wait is not decided again: the kernel sends
    /// the signal with no proposal, and the function buffers it. The queue row of the new wait stays as it is.
    /// </summary>
    [Test]
    public async Task SignalForARunThatLeftItsWaitIsBufferedAfterOneLostRace()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        await bench.RegisterSignalWaitAsync(run, "go");
        await using var otherSource = bench.NewSource("other-host");
        var other = new ProbeKernel(otherSource);
        int decisions = 0;
        string row = string.Empty;

        async ValueTask<WaitProposal> LoseTheRaceAsync(WaitSnapshot snapshot, CancellationToken cancellationToken)
        {
            decisions++;
            var winner = await other.ApplyWaitInputsAsync(
                [
                    WaitInput.Signal(run.Key, SignalDeliveryId.From("winner"), "go", "{}", Sha, expectedGeneration: null).WithProposal(new WaitProposal(
                        snapshot.Revision,
                        WaitSuccessor.WaitAt("nap", WaitTarget.Sleep(VisitId.From(U(run.N + 20)), WaitDeadline.After(TimeSpan.FromHours(1)))),
                        "{\"s\":2}")),
                ],
                new WaitInputBatchOptions(),
                cancellationToken);
            await Assert.That(Codes(winner)).IsEqualTo("Applied");
            row = await bench.TextAsync(QueueRow, "x");
            return new WaitProposal(snapshot.Revision, WaitSuccessor.Finish(RunEnd.Completed), "{\"s\":9}");
        }

        long before = bench.Exchanges.Exchanges;
        WaitInputResult result = await bench.Kernel.DeliverSignalAsync(
            WaitInput.Signal(run.Key, SignalDeliveryId.From("late"), "go", "{\"k\":1}", Sha, expectedGeneration: null),
            LoseTheRaceAsync,
            new WaitInputBatchOptions(),
            CancellationToken.None);

        await Assert.That(result.Code).IsEqualTo(WaitInputCode.Buffered);
        await Assert.That(decisions).IsEqualTo(1);
        await Assert.That(bench.Exchanges.Exchanges - before).IsEqualTo(3);
        await Assert.That(row).StartsWith("2/p1/");
        await Assert.That(await bench.TextAsync(QueueRow, "x")).IsEqualTo(row);
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision || '/' || current_node FROM bifrost_server.workflow_run)
                || ' ' || (SELECT string_agg(deduplication_id || '=' || consumed, ',' ORDER BY deduplication_id) FROM bifrost_server.workflow_signal)
            """)).IsEqualTo("Waiting/3/nap late=false,winner=true");
    }

    /// <summary>
    /// The deadline of a wait comes from the database clock or from an instant that the state recorded, never from the
    /// clock of the host. A timeout that is due moves the run to a sleep, and that sleep is not due before its time.
    /// </summary>
    [Test]
    public async Task WaitDeadlineIsTheClockSampleOfTheFunctionPlusTheDelay()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        VisitId approval = await bench.RegisterApprovalAsync(run, timeout: TimeSpan.FromMilliseconds(300));
        RunIds recorded = await bench.StartAsync("recorded");
        var instant = new DateTimeOffset(2030, 1, 2, 3, 4, 5, TimeSpan.FromHours(2));
        WaitRegistrationResult registered = await bench.Kernel.RegisterWaitAsync(
            bench.Registration(recorded, WaitTarget.Sleep(VisitId.From(U(recorded.N + 5)), WaitDeadline.At(instant)), "nap"), CancellationToken.None);
        await bench.WaitForDatabaseTimeAsync("SELECT clock_timestamp() > timeout_at FROM bifrost_server.workflow_approval WHERE scope = 'x'");
        VisitId nap = VisitId.From(U(run.N + 6));
        var options = new WaitInputBatchOptions();

        var timedOut = await bench.Kernel.ApplyWaitInputsAsync(
            [
                WaitInput.Timer(run.Key, TimerInput.ApprovalTimeout, approval, wakeToken: null, proposal: new WaitProposal(
                    RunRevision.From(2), WaitSuccessor.WaitAt("nap", WaitTarget.Sleep(nap, WaitDeadline.After(TimeSpan.FromHours(1)))), "{\"s\":3}")),
            ],
            options,
            CancellationToken.None);
        var early = await bench.Kernel.ApplyWaitInputsAsync(
            [
                WaitInput.Timer(run.Key, TimerInput.Sleep, nap, wakeToken: null, proposal: Finish(3)),
                WaitInput.Timer(recorded.Key, TimerInput.Sleep, VisitId.From(U(recorded.N + 5)), wakeToken: null, proposal: Finish(2)),
            ],
            options,
            CancellationToken.None);

        WaitApplied applied = AppliedOf(timedOut[0]);
        await Assert.That(registered.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(applied.NextVisit).IsEqualTo(nap);
        await Assert.That(applied.NextDeadline).IsEqualTo(applied.Now + TimeSpan.FromHours(1));
        await Assert.That(Codes(early)).IsEqualTo("NotDue,NotDue");
        await Assert.That(early[1].Facts.VisitDeadline).IsEqualTo(instant);
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'x')
                || ' ' || (SELECT status FROM bifrost_server.workflow_approval WHERE scope = 'x')
                || ' ' || (SELECT status || '/' || (due_at = opened_at + interval '1 hour') FROM bifrost_server.workflow_timer WHERE scope = 'x')
                || ' ' || (SELECT queue_kind || '/' || (not_before = (SELECT due_at FROM bifrost_server.workflow_timer WHERE scope = 'x'))
                           FROM bifrost_server.workflow_queue WHERE scope = 'x')
                || ' ' || (SELECT (due_at = $1)::text FROM bifrost_server.workflow_timer WHERE scope = 'recorded')
            """, instant.ToUniversalTime())).IsEqualTo("Waiting/3 TimedOut Pending/true 2/true true");
    }

    /// <summary>
    /// When the run stays locked, the delivery stores nothing and the caller gets <c>Busy</c>. The same delivery commits
    /// after the release.
    /// </summary>
    [Test]
    public async Task SignalForARunThatStaysLockedIsBusyWithNothingStored()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        await bench.RegisterSignalWaitAsync(run, "go");
        WaitInput signal = WaitInput.Signal(run.Key, SignalDeliveryId.From("sig"), "go", "{\"k\":1}", Sha, expectedGeneration: null);
        int decisions = 0;

        ValueTask<WaitProposal> DecideAsync(WaitSnapshot snapshot, CancellationToken cancellationToken)
        {
            decisions++;
            return ValueTask.FromResult(new WaitProposal(snapshot.Revision, WaitSuccessor.Finish(RunEnd.Completed), "{\"s\":9}"));
        }

        await using (await bench.HoldAsync("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'x' FOR NO KEY UPDATE"))
        {
            WaitInputResult busy = await bench.Kernel.DeliverSignalAsync(signal, DecideAsync, new WaitInputBatchOptions(), CancellationToken.None);

            await Assert.That(busy.Code).IsEqualTo(WaitInputCode.Busy);
            await Assert.That(decisions).IsEqualTo(0);
            await Assert.That(await bench.TextAsync(
                "SELECT (SELECT count(*) FROM bifrost_server.workflow_signal) || '/' || (SELECT count(*) FROM bifrost_server.workflow_queue)"))
                .IsEqualTo("0/0");
        }

        WaitInputResult applied = await bench.Kernel.DeliverSignalAsync(signal, DecideAsync, new WaitInputBatchOptions(), CancellationToken.None);

        await Assert.That(applied.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(decisions).IsEqualTo(1);
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run) || ' '
                || (SELECT deduplication_id || '/' || consumed FROM bifrost_server.workflow_signal)
            """)).IsEqualTo("Succeeded/3 sig/true");
    }

    /// <summary>
    /// A signal for a run whose run row or generation row another session holds gets the answer of its stored signal row
    /// (U-17). The same content of a consumed signal is <c>Duplicate</c> with its cursor, other content with that
    /// delivery id is <c>Conflict</c>, and a new signal or a signal that is stored and not consumed stays <c>Busy</c>.
    /// Nothing is written. Before, each of these items was <c>Busy</c>, and a replay of a signal that the run consumed
    /// went back to its sender as "send it again".
    /// </summary>
    [Test]
    public async Task SignalReplayForAHeldRunGetsTheAnswerOfItsStoredSignal()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds consumed = await bench.StartAsync("x");
        await bench.RegisterSignalWaitAsync(consumed, "go");
        RunIds buffered = await bench.StartAsync("y");
        WaitInput signal = WaitInput.Signal(consumed.Key, SignalDeliveryId.From("sig"), "go", "{\"k\":1}", Sha, expectedGeneration: null);
        WaitInput kept = WaitInput.Signal(buffered.Key, SignalDeliveryId.From("kept"), "go", "{}", Sha, expectedGeneration: null);

        static ValueTask<WaitProposal> DecideAsync(WaitSnapshot snapshot, CancellationToken cancellationToken) =>
            ValueTask.FromResult(new WaitProposal(snapshot.Revision, WaitSuccessor.Finish(RunEnd.Completed), "{\"s\":9}"));

        await Assert.That((await bench.Kernel.DeliverSignalAsync(signal, DecideAsync, new WaitInputBatchOptions(), CancellationToken.None)).Code)
            .IsEqualTo(WaitInputCode.Applied);
        await Assert.That((await bench.Kernel.DeliverSignalAsync(kept, DecideAsync, new WaitInputBatchOptions(), CancellationToken.None)).Code)
            .IsEqualTo(WaitInputCode.Buffered);
        const string Stored =
            "SELECT string_agg(scope || '/' || deduplication_id || '/' || consumed || '/' || payload::text, ',' ORDER BY scope) FROM bifrost_server.workflow_signal";
        string before = await bench.TextAsync(Stored);
        string cursor = await bench.TextAsync("SELECT cursor_id::text FROM bifrost_server.workflow_signal WHERE deduplication_id = 'sig'");
        WaitInput[] inputs =
        [
            signal,
            WaitInput.Signal(consumed.Key, SignalDeliveryId.From("sig"), "go", "{\"k\":2}", SignalFingerprint.From("sha-2"), expectedGeneration: null),
            WaitInput.Signal(consumed.Key, SignalDeliveryId.From("new"), "go", "{}", Sha, expectedGeneration: null),
            kept,
        ];

        foreach (string hold in new[]
        {
            "SELECT 1 FROM bifrost_server.workflow_run WHERE scope IN ('x', 'y') FOR NO KEY UPDATE",
            "SELECT 1 FROM bifrost_allocation.generation WHERE tenant = 't' AND scope IN ('wf:flow@1:x', 'wf:flow@1:y') FOR UPDATE",
        })
        {
            await using (await bench.HoldAsync(hold))
            {
                var answers = await bench.Kernel.ApplyWaitInputsAsync(inputs, new WaitInputBatchOptions(), CancellationToken.None);

                await Assert.That(Codes(answers)).IsEqualTo("Duplicate,Conflict,Busy,Busy").Because(hold);
                await Assert.That(answers[0].Facts.Visit?.Value.ToString()).IsEqualTo(cursor).Because(hold);
                await Assert.That(await bench.TextAsync(Stored)).IsEqualTo(before).Because(hold);
            }
        }

        var released = await bench.Kernel.ApplyWaitInputsAsync(inputs, new WaitInputBatchOptions(), CancellationToken.None);

        await Assert.That(Codes(released)).IsEqualTo("Duplicate,Conflict,Terminal,Duplicate");
    }

    /// <summary>
    /// A signal for a run that waits takes two exchanges: the snapshot and the decision. Each further signal that is
    /// buffered behind an eligible one takes one exchange, makes no decision and leaves the run-ready row as it is.
    /// </summary>
    [Test]
    public async Task EachFurtherBufferedSignalCostsOneExchange()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds waiting = await bench.StartAsync("waiting");
        await bench.RegisterSignalWaitAsync(waiting, "go");
        RunIds run = await bench.StartAsync("x");
        var options = new WaitInputBatchOptions();
        int decisions = 0;

        ValueTask<WaitProposal> DecideAsync(WaitSnapshot snapshot, CancellationToken cancellationToken)
        {
            decisions++;
            return ValueTask.FromResult(new WaitProposal(snapshot.Revision, WaitSuccessor.Finish(RunEnd.Completed), "{\"s\":9}"));
        }

        long before = bench.Exchanges.Exchanges;
        WaitInputResult decided = await bench.Kernel.DeliverSignalAsync(
            WaitInput.Signal(waiting.Key, SignalDeliveryId.From("decided"), "go", "{}", Sha, expectedGeneration: null), DecideAsync, options, CancellationToken.None);
        await Assert.That(decided.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(bench.Exchanges.Exchanges - before).IsEqualTo(2);
        await Assert.That(decisions).IsEqualTo(1);

        WaitInputResult first = await bench.Kernel.DeliverSignalAsync(
            WaitInput.Signal(run.Key, SignalDeliveryId.From("first"), "go", "{\"k\":1}", Sha, expectedGeneration: null), DecideAsync, options, CancellationToken.None);
        await Assert.That(first.Code).IsEqualTo(WaitInputCode.Buffered);
        WaitRegistrationResult registered = await bench.Kernel.RegisterWaitAsync(
            bench.Registration(run, WaitTarget.Signal(VisitId.From(U(run.N + 5)), "go", wakeToken: null), "wait"), CancellationToken.None);
        RegisteredWait wait = registered.Match(
            applied: static data => data,
            stale: _ => Unexpected<RegisteredWait>(registered.Code),
            busy: _ => Unexpected<RegisteredWait>(registered.Code),
            notFound: _ => Unexpected<RegisteredWait>(registered.Code),
            superseded: _ => Unexpected<RegisteredWait>(registered.Code),
            terminal: _ => Unexpected<RegisteredWait>(registered.Code),
            invalid: _ => Unexpected<RegisteredWait>(registered.Code));
        await Assert.That(wait.BufferedSignal!.Delivery).IsEqualTo(SignalDeliveryId.From("first"));
        await Assert.That(wait.BufferedSignal.PayloadJson).IsEqualTo("{\"k\":1}");
        string row = await bench.TextAsync(QueueRow, "x");
        await Assert.That(row).StartsWith("6/p1/");

        for (int further = 0; further < 3; further++)
        {
            before = bench.Exchanges.Exchanges;
            WaitInputResult buffered = await bench.Kernel.DeliverSignalAsync(
                WaitInput.Signal(run.Key, SignalDeliveryId.From($"further-{further}"), "go", "{}", Sha, expectedGeneration: null), DecideAsync, options, CancellationToken.None);

            await Assert.That(buffered.Code).IsEqualTo(WaitInputCode.Buffered);
            await Assert.That(bench.Exchanges.Exchanges - before).IsEqualTo(1);
        }

        WaitInputResult replayed = await bench.Kernel.DeliverSignalAsync(
            WaitInput.Signal(run.Key, SignalDeliveryId.From("further-0"), "go", "{}", Sha, expectedGeneration: null), DecideAsync, options, CancellationToken.None);
        WaitInputResult changed = await bench.Kernel.DeliverSignalAsync(
            WaitInput.Signal(run.Key, SignalDeliveryId.From("further-0"), "go", "{\"k\":2}", SignalFingerprint.From("sha-2"), expectedGeneration: null), DecideAsync, options, CancellationToken.None);

        await Assert.That(replayed.Code).IsEqualTo(WaitInputCode.Duplicate);
        await Assert.That(changed.Code).IsEqualTo(WaitInputCode.Conflict);
        await Assert.That(decisions).IsEqualTo(1);
        await Assert.That(await bench.TextAsync(QueueRow, "x")).IsEqualTo(row);
        await Assert.That(await bench.TextAsync(
            "SELECT count(*) || '/' || count(*) FILTER (WHERE payload = '{}') FROM bifrost_server.workflow_signal WHERE scope = 'x' AND NOT consumed"))
            .IsEqualTo("4/3");
    }

    /// <summary>
    /// A batch over 128 items, or over the byte limit, goes in several calls in input order. An item that is alone over
    /// the byte limit is <c>Invalid</c>, and the other items commit.
    /// </summary>
    [Test]
    public async Task BatchOverTheItemLimitOrTheByteLimitGoesInSeveralCalls()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        var many = Enumerable.Range(0, 130)
            .Select(index => WaitInput.Signal(run.Key, SignalDeliveryId.From($"many-{index:D3}"), "go", "{}", Sha, expectedGeneration: null))
            .ToArray();

        long before = bench.Exchanges.Exchanges;
        var buffered = await bench.Kernel.ApplyWaitInputsAsync(many, new WaitInputBatchOptions(), CancellationToken.None);
        await Assert.That(bench.Exchanges.Exchanges - before).IsEqualTo(2);
        await Assert.That(buffered.Count(static result => result.Code == WaitInputCode.Buffered)).IsEqualTo(130);
        await Assert.That(await bench.TextAsync("""
            SELECT count(*) || '/' || bool_and(deduplication_id = 'many-' || lpad((rank - 1)::text, 3, '0'))
            FROM (SELECT deduplication_id, rank() OVER (ORDER BY signal_sequence) AS rank FROM bifrost_server.workflow_signal) AS s
            """)).IsEqualTo("130/true");

        WaitInput[] sized =
        [
            WaitInput.Signal(run.Key, SignalDeliveryId.From("size-0"), "go", "{\"k\":\"aaaaaaaa\"}", Sha, expectedGeneration: null),
            WaitInput.Signal(run.Key, SignalDeliveryId.From("size-1"), "go", "{\"k\":\"bbbbbbbb\"}", Sha, expectedGeneration: null),
            WaitInput.Signal(run.Key, SignalDeliveryId.From("size-2"), "go", "{\"k\":\"" + new string('c', 60) + "\"}", Sha, expectedGeneration: null),
            WaitInput.Signal(run.Key, SignalDeliveryId.From("size-3"), "go", "{\"k\":\"dddddddd\"}", Sha, expectedGeneration: null),
        ];
        before = bench.Exchanges.Exchanges;
        var limited = await bench.Kernel.ApplyWaitInputsAsync(sized, new WaitInputBatchOptions { ByteLimit = 40 }, CancellationToken.None);

        await Assert.That(Codes(limited)).IsEqualTo("Buffered,Buffered,Invalid,Buffered");
        await Assert.That(bench.Exchanges.Exchanges - before).IsEqualTo(3);
        await Assert.That(await bench.TextAsync(
            "SELECT string_agg(deduplication_id, ',' ORDER BY signal_sequence) FROM bifrost_server.workflow_signal WHERE deduplication_id LIKE 'size-%'"))
            .IsEqualTo("size-0,size-1,size-3");
    }

    /// <summary>
    /// A registration checks the claim of the caller. A lease that is not the lease of the run gives <c>Stale</c> and
    /// writes nothing. An identity with no value does not reach the store.
    /// </summary>
    [Test]
    public async Task RegistrationWithAnotherLeaseIsStaleAndWritesNothing()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        WaitRegistration registration = bench.Registration(run, WaitTarget.Approval(VisitId.From(U(run.N + 5)), wakeToken: null), "approve") with
        {
            Claim = new StepLeaseClaim(run.Claim.Work, LeaseId.From(U(run.N + 9))),
        };

        WaitRegistrationResult result = await bench.Kernel.RegisterWaitAsync(registration, CancellationToken.None);
        WaitRegistrationResult busy;
        await using (await bench.HoldAsync("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'x' FOR NO KEY UPDATE"))
        {
            busy = await bench.Kernel.RegisterWaitAsync(registration with { Claim = run.Claim, WaitForLock = false }, CancellationToken.None);
        }

        await Assert.That(result.Code).IsEqualTo(WaitInputCode.Stale);
        await Assert.That(busy.Code).IsEqualTo(WaitInputCode.Busy);
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run) || ' ' || (SELECT count(*) FROM bifrost_server.workflow_approval)
                || ' ' || (SELECT count(*) FROM bifrost_server.workflow_slot)
            """)).IsEqualTo("Running/1 0 1");
        await Assert.That(() => VisitId.From(Guid.Empty)).Throws<ArgumentException>();
        await Assert.That(() => WaitInput.Timer(run.Key, TimerInput.Sleep, default, wakeToken: null)).Throws<ArgumentException>();
        await Assert.That(() => RunRevision.From(0)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => WaitInput.Approval(default, VisitId.From(U(1)), DecisionId.From(U(2)), ApprovalOutcome.Approved, null, expectedGeneration: null)).Throws<ArgumentException>();
        await Assert.That(async () => await bench.Kernel.RegisterWaitAsync(registration with { Claim = default(StepLeaseClaim) }, CancellationToken.None))
            .Throws<ArgumentException>();
    }

    /// <summary>
    /// A step whose decision failed goes to review through the registration: the run is in review with its evidence, the
    /// pool place is free, and no visit and no queue row exist. A registration that PostgreSQL cannot store is
    /// <c>Invalid</c> and writes nothing.
    /// </summary>
    [Test]
    public async Task RegistrationMovesAStepToReviewWithItsEvidence()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        RunIds bad = await bench.StartAsync("bad");
        RunIds worse = await bench.StartAsync("worse");
        var failure = new DecisionFailure(DecisionInputKind.Job, "result does not fit", "first", U(run.N + 1).ToString("D"), "{\"path\":\"/total\"}");

        WaitRegistrationResult review = await bench.Kernel.RegisterWaitAsync(
            bench.Registration(run, WaitTarget.Review(VisitId.From(U(run.N + 5)), failure), "first"), CancellationToken.None);
        WaitRegistrationResult invalidState = await bench.Kernel.RegisterWaitAsync(
            bench.Registration(bad, WaitTarget.Approval(VisitId.From(U(bad.N + 5)), wakeToken: null), "approve") with { StateJson = "{\"v\":\"\\u0000\"}" },
            CancellationToken.None);
        WaitRegistrationResult invalidEvidence = await bench.Kernel.RegisterWaitAsync(
            bench.Registration(
                worse,
                WaitTarget.Review(VisitId.From(U(worse.N + 5)), failure with { EvidenceJson = "{\"v\":\"\\ud800\"}" }),
                "first"),
            CancellationToken.None);

        await Assert.That(review.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(invalidState.Code).IsEqualTo(WaitInputCode.Invalid);
        await Assert.That(invalidEvidence.Code).IsEqualTo(WaitInputCode.Invalid);
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT string_agg(scope || '=' || status || '/' || revision, ',' ORDER BY scope) FROM bifrost_server.workflow_run)
                || ' ' || (SELECT string_agg(scope || ':' || reason || '/' || node_key || '/' || input_kind || '/' || (evidence->>'path'), ',')
                           FROM bifrost_server.workflow_decision_failure)
                || ' slots=' || (SELECT string_agg(scope, ',' ORDER BY scope) FROM bifrost_server.workflow_slot)
                || ' queue=' || (SELECT count(*) FROM bifrost_server.workflow_queue)
                || ' visits=' || (SELECT count(*) FROM bifrost_server.workflow_approval)
            """)).IsEqualTo("bad=Running/1,worse=Running/1,x=ReviewRequired/2 x:result does not fit/first/0//total slots=bad,worse queue=0 visits=0");
    }

    private static Guid U(int n) => new($"00000000-0000-0000-0000-{n:D12}");

    private static WaitProposal Finish(int revision) => new(RunRevision.From(revision), WaitSuccessor.Finish(RunEnd.Completed), "{\"s\":3}");

    private static WaitProposal Review(int revision, DecisionFailure failure) => new(RunRevision.From(revision), WaitSuccessor.Review(failure), "{\"s\":2}");

    private static string Codes(IReadOnlyList<WaitInputResult> results) => string.Join(',', results.Select(static result => result.Code));

    private static T Unexpected<T>(WaitInputCode code) => throw new InvalidOperationException($"The result {code} is not the expected case.");

    private static WaitApplied AppliedOf(WaitInputResult result) => result.Match(
        applied: static data => data,
        duplicate: _ => Unexpected<WaitApplied>(result.Code),
        decidedNotAdvanced: _ => Unexpected<WaitApplied>(result.Code),
        buffered: _ => Unexpected<WaitApplied>(result.Code),
        waitingForDecision: _ => Unexpected<WaitApplied>(result.Code),
        stale: _ => Unexpected<WaitApplied>(result.Code),
        busy: _ => Unexpected<WaitApplied>(result.Code),
        conflict: _ => Unexpected<WaitApplied>(result.Code),
        forbidden: _ => Unexpected<WaitApplied>(result.Code),
        notFound: _ => Unexpected<WaitApplied>(result.Code),
        superseded: _ => Unexpected<WaitApplied>(result.Code),
        terminal: _ => Unexpected<WaitApplied>(result.Code),
        expired: _ => Unexpected<WaitApplied>(result.Code),
        notDue: _ => Unexpected<WaitApplied>(result.Code),
        invalid: _ => Unexpected<WaitApplied>(result.Code));

    private static WaitSavedDecision SavedOf(WaitInputResult result) => result.Match(
        applied: _ => Unexpected<WaitSavedDecision>(result.Code),
        duplicate: _ => Unexpected<WaitSavedDecision>(result.Code),
        decidedNotAdvanced: static data => data,
        buffered: _ => Unexpected<WaitSavedDecision>(result.Code),
        waitingForDecision: _ => Unexpected<WaitSavedDecision>(result.Code),
        stale: _ => Unexpected<WaitSavedDecision>(result.Code),
        busy: _ => Unexpected<WaitSavedDecision>(result.Code),
        conflict: _ => Unexpected<WaitSavedDecision>(result.Code),
        forbidden: _ => Unexpected<WaitSavedDecision>(result.Code),
        notFound: _ => Unexpected<WaitSavedDecision>(result.Code),
        superseded: _ => Unexpected<WaitSavedDecision>(result.Code),
        terminal: _ => Unexpected<WaitSavedDecision>(result.Code),
        expired: _ => Unexpected<WaitSavedDecision>(result.Code),
        notDue: _ => Unexpected<WaitSavedDecision>(result.Code),
        invalid: _ => Unexpected<WaitSavedDecision>(result.Code));

    private static async Task<string> CrossedKernelAsync(
        ProbeKernel kernel, RunIds firstRun, VisitId firstVisit, RunIds secondRun, VisitId secondVisit, int decision, WaitInputBatchOptions options, CancellationToken cancellationToken) =>
        Codes(await kernel.ApplyWaitInputsAsync(
            [
                WaitInput.Approval(firstRun.Key, firstVisit, DecisionId.From(U(decision)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)),
                WaitInput.Approval(secondRun.Key, secondVisit, DecisionId.From(U(decision + 1)), ApprovalOutcome.Approved, "amy", expectedGeneration: null, proposal: Finish(2)),
            ],
            options,
            cancellationToken));

    private static async Task<string> CrossedSqlAsync(
        NpgsqlDataSource source, QualifiedPgObject function, RunIds firstRun, VisitId firstVisit, RunIds secondRun, VisitId secondVisit, int decision, CancellationToken cancellationToken)
    {
        await using var command = source.CreateCommand($"""
            SELECT string_agg(o_code::text, ',' ORDER BY o_ord)
            FROM {function}('', 'p1', ARRAY[0, 1], ARRAY['t', 't'], ARRAY['flow', 'flow'], ARRAY[1, 1], ARRAY[$1, $2],
                ARRAY[1, 1]::bigint[], ARRAY[2, 2], ARRAY[1, 1]::smallint[], ARRAY[$3, $4]::uuid[], ARRAY[$5, $6]::text[],
                ARRAY['Approved', 'Approved'], p_next_status => ARRAY['Completed', 'Completed'], p_state => ARRAY['{"s":3}', '{"s":3}'],
                p_wait => true)
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(firstRun.Key.Scope)
            .Text(secondRun.Key.Scope)
            .Uuid(firstVisit.Value)
            .Uuid(secondVisit.Value)
            .Text(U(decision).ToString("D"))
            .Text(U(decision + 1).ToString("D"));
        return await command.ExecuteScalarAsync(cancellationToken) as string ?? string.Empty;
    }

    // Both workers have consumed their start entries. Only their parent could be claimed.
    [Test]
    public async Task ColdDiscoveryMatchesTheClaimantBeforeAndAfterTheLastArmSettles()
    {
        await using var bench = await Bench.CreateAsync();
        await using var reader = bench.NewSource("cold-after-fork");
        var scope = ColdScope(reader);
        var run = await bench.StartAsync("x");
        var barrier = VisitId.From(U(run.N + 50));
        var start = ForkStart(run, barrier, ArmsOf(run, "x", 2));
        var started = await bench.Kernel.StartChildrenAsync(start, default);
        await Assert.That(started.Code).IsEqualTo(WaitInputCode.Applied);
        await bench.ExecuteAsync("DELETE FROM bifrost_server.workflow_queue WHERE scope LIKE 'x-arm-%'");
        for (var index = 0; index < 2; index++)
        {
            var arm = $"x-arm-{index:D2}";
            await Assert.That(await bench.TextAsync(SettleSql, (object)new[] { arm })).IsEqualTo("1");
            await bench.ExecuteAsync(SettleArmSql, arm, barrier.Value, index, "Completed");
            var plan = await WorkflowWakePlan.ReadAsync(scope, null, default);
            await Assert.That(plan.GetType()).IsEqualTo(index == 0 ? typeof(WorkflowWakePlan.Idle) : typeof(WorkflowWakePlan.Ready));
            await Assert.That(await bench.TextAsync("""
                SELECT count(*)::text FROM bifrost_server.claim_due_waits_v2('p1', interval '1 hour', 10, false, '', ARRAY[]::uuid[], ARRAY[]::uuid[])
                WHERE NOT o_is_horizon AND o_queue_kind=6 AND o_scope='x' AND o_revision=2
                """)).IsEqualTo(index == 0 ? "0" : "1");
        }
    }

    // Preserve the parent and its real link or barrier, but isolate history from the workers' queue.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task HeldParentWakesForTheUnstampedHistoryOnlyInItsService(bool fork)
    {
        await using var bench = await Bench.CreateAsync();
        await using var reader = bench.NewSource("after-settlement");
        var run = await bench.StartAsync("x");
        var id = U(run.N + 50);
        var scope = new WorkflowWakeScope(reader, "embedded", () => [new("elsewhere", 1, 1)], [], () => true);
        var name = fork ? "x-arm-00" : "child-x";
        var start = fork
            ? ForkStart(run, VisitId.From(id), ArmsOf(run, "x", 2))
            : ChildStart(run, ChildCallId.From(id), name);
        await Assert.That((await bench.Kernel.StartChildrenAsync(start, default)).Code).IsEqualTo(WaitInputCode.Applied);
        await bench.ExecuteAsync("UPDATE bifrost_server.workflow_run SET service_schema='embedded' WHERE scope='x'");
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Idle>();
        await using (await bench.HoldAsync("SELECT 1 FROM bifrost_server.workflow_run WHERE scope='x' FOR NO KEY UPDATE"))
        {
            await Assert.That(await bench.TextAsync(SettleSql, (object)new[] { name })).IsEqualTo("1");
            if (fork) await bench.ExecuteAsync(SettleArmSql, name, id, 0, "Completed");
            else await bench.ExecuteAsync(SettleChildSql, name, id);
            await Assert.That(await bench.Kernel.StampHeldSettlementsAsync(64, default)).IsZero();
        }

        await Assert.That(await WorkflowWakePlan.ReadAsync(scope with { ServiceSchema = "other" }, null, default))
            .IsTypeOf<WorkflowWakePlan.Idle>();
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Ready>();
        await Assert.That(await bench.Kernel.StampHeldSettlementsAsync(64, default)).IsEqualTo(1);
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, null, default)).IsTypeOf<WorkflowWakePlan.Idle>();
        await Assert.That(await bench.Kernel.StampHeldSettlementsAsync(64, default)).IsZero();
    }

    [Test]
    public async Task ColdDiscoveryMatchesEveryRegisteredDeadlineAndTheClaimant()
    {
        await using var bench = await Bench.CreateAsync();
        await using var reader = bench.NewSource("cold-after-registration");
        var scope = ColdScope(reader);
        foreach (var minute in new[] { 45, 60, 8, 19, 3, 9 })
        {
            var run = await bench.StartAsync($"wait-{minute}");
            if (minute % 2 == 0)
            {
                await bench.RegisterApprovalAsync(run, timeout: TimeSpan.FromMinutes(minute));
            }
            else
            {
                var target = WaitTarget.Sleep(VisitId.From(U(run.N + 5)), WaitDeadline.After(TimeSpan.FromMinutes(minute)));
                var registration = await bench.Kernel.RegisterWaitAsync(bench.Registration(run, target, "nap"), default);
                await Assert.That(registration.Code).IsEqualTo(WaitInputCode.Applied);
            }

            var plan = await WorkflowWakePlan.ReadAsync(scope, null, default);
            await Assert.That(plan).IsTypeOf<WorkflowWakePlan.Scheduled>();
            var scheduled = (WorkflowWakePlan.Scheduled)plan;
            await using var query = reader.CreateCommand("""
                SELECT min(not_before) FROM bifrost_server.workflow_queue
                """);
            await Assert.That((DateTime)(await query.ExecuteScalarAsync())!).IsEqualTo(scheduled.ObservedAt + scheduled.Delay);
            await Assert.That(await bench.TextAsync("""
                SELECT count(*)::text FROM bifrost_server.claim_due_waits_v2('p1', interval '1 minute', 10, false, '', ARRAY[]::uuid[], ARRAY[]::uuid[])
                WHERE NOT o_is_horizon
                """)).IsEqualTo("0");
        }
    }

    private static WorkflowWakeScope ColdScope(NpgsqlDataSource source) =>
        new(source, string.Empty, () => [new("p1", 1, 1)], [], () => true);

    /// <summary>The ids of one started run.</summary>
    /// <param name="Key">The run key.</param>
    /// <param name="Claim">The work and the lease of its first step.</param>
    /// <param name="N">The number from which the fixed ids of the run come.</param>
    private sealed record RunIds(RunKey Key, StepLeaseClaim Claim, int N);

    /// <summary>A kernel over one data source, with the settings of the server host: an empty service schema.</summary>
    private sealed class ProbeKernel(NpgsqlDataSource dataSource) : WorkflowKernel
    {
        protected override NpgsqlDataSource DataSource => dataSource;

        protected override string DefaultPool => "p1";

        protected override TimeSpan StepLeaseDuration => TimeSpan.FromMinutes(1);

        /// <summary>Gets the detached tasks of the kernel, as the owner of a host kernel keeps them.</summary>
        public ConcurrentBag<Task> Detached { get; } = [];

        /// <summary>Gets the life of the host of the kernel.</summary>
        public CancellationToken Life { get; init; }

        /// <summary>Gets a value indicating whether the composition lane takes its locks in one order. False is the broken control.</summary>
        public bool LocksFirst { get; init; } = true;

        protected override CancellationToken LifetimeToken => this.Life;

        protected internal override bool ChildrenLaneLocksFirst => this.LocksFirst;

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) => "{}";

        protected override void TrackDetached(Task task) => this.Detached.Add(task);
    }

    /// <summary>A session that holds row locks in an open transaction until the test commits it or disposes it.</summary>
    private sealed class Holder(WorkflowConnectionScope scope, NpgsqlTransaction transaction) : IAsyncDisposable
    {
        public NpgsqlTransaction Transaction => transaction;

        public int ProcessId => scope.Connection.ProcessID;

        public async ValueTask DisposeAsync()
        {
            await using var owner = scope;
            await transaction.DisposeAsync();
        }
    }

    /// <summary>A private database with the stores and the fixture, a kernel whose exchanges are counted, and SQL helpers.</summary>
    private sealed class Bench : IAsyncDisposable
    {
        private readonly string adminConnectionString;
        private readonly string connectionString;
        private readonly string name;
        private readonly NpgsqlDataSource observer;
        private readonly NpgsqlDataSource kernelSource;
        private int nextRun = 1000;

        private Bench(string adminConnectionString, string connectionString, string name)
        {
            this.adminConnectionString = adminConnectionString;
            this.connectionString = connectionString;
            this.name = name;
            this.observer = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
            this.Exchanges = ExchangeCounter.Open(new NpgsqlConnectionStringBuilder(connectionString) { ApplicationName = "kernel" }.ConnectionString);
            this.kernelSource = this.Exchanges.DataSource;
            this.Kernel = new ProbeKernel(this.kernelSource);
        }

        /// <summary>Gets the connection string of the private database, for a session that is not the kernel.</summary>
        public string ConnectionString => this.connectionString;

        /// <summary>Gets the data source of the kernel with the shared counter of its exchanges.</summary>
        public ExchangeCounter.CountedSource Exchanges { get; }

        public ProbeKernel Kernel { get; }

        public static async Task<Bench> CreateAsync()
        {
            string? baseConnection = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
            if (string.IsNullOrEmpty(baseConnection))
            {
                throw new InvalidOperationException(
                    "Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server. A wait-input case that does not run is a failure.");
            }

            var (name, connectionString, admin) = await PostgresTestTemplateDatabase.CreateFromTemplateAsync(
                baseConnection,
                "kernel-wait-input-v1",
                "bifrost_wi",
                InitializeTemplateAsync);

            var bench = new Bench(admin, connectionString, name);
            try
            {
                await using (var warmScope = await WorkflowConnectionScope.OpenAsync(bench.kernelSource))
                {
                    var warm = warmScope.Connection;
                    await using var ping = new NpgsqlCommand("SELECT 1", warm);
                    await ping.ExecuteScalarAsync();
                }

                return bench;
            }
            catch
            {
                await bench.DisposeAsync();
                throw;
            }

            static async Task InitializeTemplateAsync(string templateConnection, CancellationToken ct)
            {
                await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(templateConnection, ct);
                var connection = connectionScope.Connection;
                await using (var transaction = await connection.BeginTransactionAsync(ct))
                {
                    await new PostgresAllocator().InitializeAsync(transaction, ct);
                    await FencedCommit.CommitOnceAsync(transaction, ct);
                }

                foreach (string store in (string[])["effects", "workflow"])
                {
                    await using var transaction = await connection.BeginTransactionAsync(ct);
                    await SchemaMigrator.ApplyAsync(store, SchemaMigrator.CurrentTarget(store), transaction, ct);
                    await FencedCommit.CommitOnceAsync(transaction, ct);
                }

                await using var fixtureCmd = new NpgsqlCommand(Fixture, connection);
                await fixtureCmd.ExecuteNonQueryAsync(ct);
            }
        }

        public NpgsqlDataSource NewSource(string applicationName) =>
            BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(this.connectionString) { ApplicationName = applicationName }.ConnectionString);

        public Task ExecuteAsync(string sql, params object[] arguments) =>
            this.ExecuteAsync(sql, CancellationToken.None, arguments);

        public async Task ExecuteAsync(string sql, CancellationToken cancellationToken, params object[] arguments)
        {
            await using var command = this.observer.CreateCommand(sql);
            foreach (object argument in arguments)
            {
                PgParamBuilder.For(command.Parameters).Dynamic(argument);
            }

            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        public async Task<string> TextAsync(string sql, params object[] arguments)
        {
            await using var command = this.observer.CreateCommand(sql);
            foreach (object argument in arguments)
            {
                PgParamBuilder.For(command.Parameters).Dynamic(argument);
            }

            return await command.ExecuteScalarAsync() as string ?? string.Empty;
        }

        public async Task<RunIds> StartAsync(string scope)
        {
            int n = Interlocked.Add(ref this.nextRun, 100);
            string started = await this.TextAsync("SELECT kt.start($1, $2)", scope, n);
            if (started != "2:true")
            {
                throw new InvalidOperationException($"The run '{scope}' did not start with a lease: {started}.");
            }

            return new RunIds(RunKey.From("t", "flow", 1, scope), new StepLeaseClaim(WorkId.From(U(n + 2)), LeaseId.From(U(n + 3))), n);
        }

        public WaitRegistration Registration(RunIds run, WaitTarget wait, string node) => new()
        {
            Run = run.Key,
            Generation = RunGeneration.From(1),
            Revision = RunRevision.From(1),
            Claim = run.Claim,
            Wait = wait,
            Node = node,
            StateJson = "{\"s\":2}",
        };

        public async Task<VisitId> RegisterApprovalAsync(RunIds run, string? requiredGrant = null, TimeSpan? timeout = null)
        {
            VisitId visit = VisitId.From(U(run.N + 5));
            WaitDeadline? deadline = timeout is { } delay ? WaitDeadline.After(delay) : null;
            WaitRegistrationResult result = await this.Kernel.RegisterWaitAsync(
                this.Registration(run, WaitTarget.Approval(visit, requiredGrant: requiredGrant, wakeToken: null, timeout: deadline), "approve"), CancellationToken.None);
            return result.Code == WaitInputCode.Applied
                ? visit
                : throw new InvalidOperationException($"The approval of '{run.Key.Scope}' was not registered: {result.Code}.");
        }

        public async Task<VisitId> RegisterSignalWaitAsync(RunIds run, string signalName)
        {
            VisitId visit = VisitId.From(U(run.N + 5));
            WaitRegistrationResult result = await this.Kernel.RegisterWaitAsync(
                this.Registration(run, WaitTarget.Signal(visit, signalName, wakeToken: null), "wait"), CancellationToken.None);
            return result.Code == WaitInputCode.Applied
                ? visit
                : throw new InvalidOperationException($"The signal wait of '{run.Key.Scope}' was not registered: {result.Code}.");
        }

        public async Task<Holder> HoldAsync(string sql)
        {
            var scope = await WorkflowConnectionScope.OpenAsync(this.observer);
            try
            {
                var transaction = await scope.Connection.BeginTransactionAsync();
                await using var command = new NpgsqlCommand(sql, scope.Connection, transaction);
                if (await command.ExecuteScalarAsync() is null)
                {
                    throw new InvalidOperationException("The holder locked no row, so the case proves nothing.");
                }

                return new Holder(scope, transaction);
            }
            catch
            {
                await scope.DisposeAsync();
                throw;
            }
        }

        /// <summary>
        /// Returns when the sessions that block the active session of <paramref name="applicationName"/> satisfy
        /// <paramref name="reached"/>. A call that ends first is a failure, because the schedule did not happen.
        /// </summary>
        public async Task WaitUntilAsync(string applicationName, Func<int[], bool> reached, Task call, CancellationToken cancellationToken)
        {
            await using var command = this.observer.CreateCommand("""
                SELECT COALESCE((
                    SELECT pg_blocking_pids(a.pid) FROM pg_stat_activity AS a
                    WHERE a.application_name = $1 AND a.datname = current_database() AND a.state = 'active'
                    LIMIT 1), '{}'::integer[])
                """);
            PgParamBuilder.For(command.Parameters).Text(applicationName);
            while (!reached((int[])(await command.ExecuteScalarAsync(cancellationToken))!))
            {
                if (call.IsCompleted)
                {
                    throw new InvalidOperationException($"The call of '{applicationName}' ended before it waited for the lock, so the case proves nothing.");
                }

                await Task.Delay(10, cancellationToken);
            }
        }

        /// <summary>Returns when <paramref name="dueSql"/> observes a deadline in the past.</summary>
        public async Task WaitForDatabaseTimeAsync(string dueSql)
        {
            using var deadline = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
            await using var command = this.observer.CreateCommand(dueSql);
            while (await command.ExecuteScalarAsync(deadline.Token) is not true)
            {
                await Task.Delay(20, deadline.Token);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await this.Exchanges.DisposeAsync();
            await this.observer.DisposeAsync();
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(this.adminConnectionString);
            var connection = connectionScope.Connection;
            await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(this.name)} WITH (FORCE)", connection);
            await drop.ExecuteNonQueryAsync();
        }
    }
}
