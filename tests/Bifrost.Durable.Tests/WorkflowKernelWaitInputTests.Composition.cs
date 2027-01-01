// =============================================================================
// <copyright file="WorkflowKernelWaitInputTests.Composition.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Workflow.Kernel;
using static Bifrost.Durable.Workflow.Kernel.WorkflowKernel;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowKernelWaitInputTests
{
    /// <summary>Writes the settlement of one child, as the commit of its end does.</summary>
    private const string SettleChildSql = """
        SELECT bifrost_server.kernel_side_records_v1(
            clock_timestamp(), ARRAY[0], ARRAY[wr.run_id], ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[wr.scope], ARRAY[1::bigint], ARRAY[1],
            ARRAY[0], ARRAY[2::smallint], ARRAY[$2::uuid], ARRAY[NULL::uuid], ARRAY[NULL::uuid], ARRAY[NULL::integer], NULL,
            ARRAY['Completed'], NULL, NULL, NULL, NULL)
        FROM bifrost_server.workflow_run AS wr WHERE wr.scope = $1
        """;

    /// <summary>Writes the settlement of one fork arm with the given outcome, as the commit of its end does.</summary>
    private const string SettleArmSql = """
        SELECT bifrost_server.kernel_side_records_v1(
            clock_timestamp(), ARRAY[0], ARRAY[wr.run_id], ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY[wr.scope], ARRAY[1::bigint], ARRAY[1],
            ARRAY[0], ARRAY[3::smallint], ARRAY[$2::uuid], ARRAY[NULL::uuid], ARRAY[NULL::uuid], ARRAY[$3::integer], NULL,
            ARRAY[$4::text], NULL, NULL, NULL, NULL)
        FROM bifrost_server.workflow_run AS wr WHERE wr.scope = $1
        """;

    /// <summary>
    /// Decision (a) of DR-8. The refill of an open child set is one call of the composition command. It consumes one
    /// settled member, writes the folded state at the next revision, moves the members that still run to the new wait
    /// and starts the new member, in one exchange. A refill that starts no member is valid, and a member that settled
    /// before the refill wakes the parent again.
    /// </summary>
    /// <remarks>
    /// Control: a refill that consumes a member that did not settle writes nothing and is <c>Stale</c>. The replay of a
    /// refill that was applied writes nothing and is <c>Conflict</c>, because the run of its new member exists.
    /// </remarks>
    [Test]
    public async Task RefillOfAChildSetConsumesOneMemberAndStartsMoreInOneExchange()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        VisitId firstWait = VisitId.From(U(run.N + 70));
        VisitId secondWait = VisitId.From(U(run.N + 80));
        VisitId thirdWait = VisitId.From(U(run.N + 90));
        ChildCallId one = ChildCallId.From(U(run.N + 71));
        ChildCallId two = ChildCallId.From(U(run.N + 72));
        ChildCallId three = ChildCallId.From(U(run.N + 81));
        ChildrenStart first = SetStart(run, 1, firstWait, [one, two], [Member(run, "set-1", one, "a", 1), Member(run, "set-2", two, "b", 2)]) with { Claim = run.Claim };
        ChildrenStart refill = SetStart(run, 2, secondWait, [two, three], [Member(run, "set-3", three, "c", 3)]) with
        {
            Consumed = one,
            StateJson = "{\"s\":3}",
            MembersJson = "[{\"k\":\"b\"},{\"k\":\"c\"}]",
        };

        ChildrenStartResult opened = await bench.Kernel.StartChildrenAsync(first, CancellationToken.None);
        ChildrenStartResult early = await bench.Kernel.StartChildrenAsync(refill, CancellationToken.None);

        await Assert.That(opened.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(early.Code).IsEqualTo(WaitInputCode.Stale);
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'x')
                || ' waits=' || (SELECT count(*) FROM bifrost_server.workflow_child_wait)
                || ' runs=' || (SELECT count(*) FROM bifrost_server.workflow_run WHERE scope LIKE 'set-%')
            """)).IsEqualTo("Waiting/2 waits=1 runs=2");

        await Assert.That(await bench.TextAsync(SettleSql, (object)new[] { "set-1" })).IsEqualTo("1");
        await bench.ExecuteAsync(SettleChildSql, "set-1", one.Value);
        RunSnapshot? before = await bench.Kernel.ReadRunSnapshotAsync(run.Key, null, CancellationToken.None);

        await Assert.That(await bench.TextAsync(
            "SELECT queue_kind || '/' || invocation_id FROM bifrost_server.workflow_queue WHERE scope = 'x'")).IsEqualTo($"6/{firstWait.Value:D}");
        await Assert.That(string.Join(',', before!.Children.Select(static child => child.ItemKey + "=" + (child.Outcome ?? "runs") + "/" + child.CanWin)))
            .IsEqualTo("a=Completed/True,b=runs/True");

        long exchanges = bench.Exchanges.Exchanges;
        ChildrenStartResult refilled = await bench.Kernel.StartChildrenAsync(refill, CancellationToken.None);
        long refillExchanges = bench.Exchanges.Exchanges - exchanges;
        ChildrenStartResult replay = await bench.Kernel.StartChildrenAsync(refill, CancellationToken.None);

        await Assert.That(refilled.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(refillExchanges).IsEqualTo(1);
        await Assert.That(StartedOf(refilled).Started).IsEqualTo(1);
        await Assert.That(replay.Code).IsEqualTo(WaitInputCode.Conflict);
        await Assert.That(await bench.TextAsync(
            """
            SELECT (SELECT status || '/' || revision || '/' || current_node FROM bifrost_server.workflow_run WHERE scope = 'x')
                || ' state=' || (SELECT NULLIF(state_envelope, '')::jsonb->>'s' FROM bifrost_server.workflow_checkpoint AS c
                                 JOIN bifrost_server.workflow_run AS r ON r.run_id = c.run_id WHERE r.scope = 'x' AND c.revision = 3)
                || ' old=' || (SELECT (winner_call_id = $2)::text || '/' || (successor_cursor_id = $3)::text || '/' || (resolved_at IS NOT NULL)::text
                               FROM bifrost_server.workflow_child_wait WHERE wait_id = $1)
                || ' won=' || (SELECT (consumed_by_wait_id = $1)::text FROM bifrost_server.workflow_child_link WHERE call_id = $2)
                || ' kept=' || (SELECT (wait_id = $3)::text || '/' || parent_revision FROM bifrost_server.workflow_child_link WHERE child_scope = 'set-2')
                || ' new=' || (SELECT (wait_id = $3)::text || '/' || parent_revision || '/' || parent_pool FROM bifrost_server.workflow_child_link WHERE child_scope = 'set-3')
                || ' run=' || (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'set-3')
                || ' wake=' || (SELECT count(*) FROM bifrost_server.workflow_queue WHERE scope = 'x')
            """,
            firstWait.Value,
            one.Value,
            secondWait.Value)).IsEqualTo("Waiting/3/call state=3 old=true/true/true won=true kept=true/3 new=true/3/p1 run=Running/1 wake=0");

        await Assert.That(await bench.TextAsync(SettleSql, (object)new[] { "set-3" })).IsEqualTo("1");
        await bench.ExecuteAsync(SettleChildSql, "set-3", three.Value);
        await Assert.That(await bench.TextAsync(SettleSql, (object)new[] { "set-2" })).IsEqualTo("1");
        await bench.ExecuteAsync(SettleChildSql, "set-2", two.Value);
        ChildrenStartResult drained = await bench.Kernel.StartChildrenAsync(
            SetStart(run, 3, thirdWait, [three], []) with { Consumed = two, StateJson = "{\"s\":4}" }, CancellationToken.None);
        RunSnapshot? after = await bench.Kernel.ReadRunSnapshotAsync(run.Key, null, CancellationToken.None);

        await Assert.That(drained.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(StartedOf(drained).Started).IsEqualTo(0);
        await Assert.That(await bench.TextAsync(
            "SELECT queue_kind || '/' || invocation_id FROM bifrost_server.workflow_queue WHERE scope = 'x'")).IsEqualTo($"6/{thirdWait.Value:D}");
        await Assert.That(after!.Revision).IsEqualTo(4);
        await Assert.That(after.Visit).IsEqualTo(thirdWait.Value);
        await Assert.That(string.Join(',', after.Children.Select(static child => child.ItemKey + "=" + (child.Outcome ?? "runs") + "/" + child.CanWin)))
            .IsEqualTo("c=Completed/True");
    }

    /// <summary>
    /// Decision (d) of DR-8. The barrier has no quiescing step. An arm that fails writes its outcome, and the parent
    /// gets no wake while another arm runs: a join that is sent early is <c>NotDue</c>. The last arm wakes the parent,
    /// and one snapshot then shows each outcome, so the planner can choose the merge or the rollback.
    /// </summary>
    /// <remarks>
    /// Control: on a second barrier the test sets the count of the remaining arms to zero while an arm still runs. The
    /// same early join is then applied, so the first result comes from the count and not from the test.
    /// </remarks>
    [Test]
    public async Task AFailedArmWaitsForTheLastArmBeforeTheParentWakes()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        RunIds control = await bench.StartAsync("y");
        VisitId barrier = VisitId.From(U(run.N + 50));
        VisitId controlBarrier = VisitId.From(U(control.N + 50));
        ChildrenStartResult started = await bench.Kernel.StartChildrenAsync(ForkStart(run, barrier, ArmsOf(run, "x", 3)), CancellationToken.None);
        ChildrenStartResult controlStarted = await bench.Kernel.StartChildrenAsync(
            ForkStart(control, controlBarrier, ArmsOf(control, "y", 2)), CancellationToken.None);
        await Assert.That(started.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(controlStarted.Code).IsEqualTo(WaitInputCode.Applied);

        await Assert.That(await bench.TextAsync(SettleSql, (object)new[] { "x-arm-00" })).IsEqualTo("1");
        await bench.ExecuteAsync(SettleArmSql, "x-arm-00", barrier.Value, 0, "Failed");
        RunSnapshot? pending = await bench.Kernel.ReadRunSnapshotAsync(run.Key, null, CancellationToken.None);
        WaitProposal join = new(RunRevision.From(2), WaitSuccessor.Finish(RunEnd.Failed), "{\"joined\":true}");
        var early = await bench.Kernel.ApplyWaitInputsAsync([WaitInput.JoinWake(run.Key, barrier, join)], new WaitInputBatchOptions(), CancellationToken.None);

        await Assert.That(pending!.VisitStatus).IsEqualTo("Pending");
        await Assert.That(Codes(early)).IsEqualTo("NotDue");
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'x')
                || ' barrier=' || (SELECT remaining_arms || '/' || failed_reason || '/' || joined::text FROM bifrost_server.workflow_join_barrier WHERE scope = 'x')
                || ' wake=' || (SELECT count(*) FROM bifrost_server.workflow_queue WHERE scope = 'x')
            """)).IsEqualTo("Waiting/2 barrier=2/Failed/false wake=0");

        await Assert.That(await bench.TextAsync(SettleSql, (object)new[] { "y-arm-00" })).IsEqualTo("1");
        await bench.ExecuteAsync(SettleArmSql, "y-arm-00", controlBarrier.Value, 0, "Failed");
        await bench.ExecuteAsync("UPDATE bifrost_server.workflow_join_barrier SET remaining_arms = 0 WHERE scope = 'y'");
        var broken = await bench.Kernel.ApplyWaitInputsAsync(
            [WaitInput.JoinWake(control.Key, controlBarrier, join)], new WaitInputBatchOptions(), CancellationToken.None);
        await Assert.That(Codes(broken)).IsEqualTo("Applied");

        await Assert.That(await bench.TextAsync(SettleSql, (object)new[] { "x-arm-01", "x-arm-02" })).IsEqualTo("2");
        await bench.ExecuteAsync(SettleArmSql, "x-arm-01", barrier.Value, 1, "Completed");
        await bench.ExecuteAsync(SettleArmSql, "x-arm-02", barrier.Value, 2, "Completed");
        RunSnapshot? ready = await bench.Kernel.ReadRunSnapshotAsync(run.Key, null, CancellationToken.None);
        var first = await bench.Kernel.ApplyWaitInputsAsync([WaitInput.JoinWake(run.Key, barrier, join)], new WaitInputBatchOptions(), CancellationToken.None);
        var second = await bench.Kernel.ApplyWaitInputsAsync([WaitInput.JoinWake(run.Key, barrier, join)], new WaitInputBatchOptions(), CancellationToken.None);

        await Assert.That(ready!.VisitStatus).IsEqualTo("Failed");
        await Assert.That(string.Join(',', ready.Arms.Select(static arm => arm.ArmIndex + "=" + arm.Outcome))).IsEqualTo("0=Failed,1=Completed,2=Completed");
        await Assert.That(Codes(first)).IsEqualTo("Applied");
        await Assert.That(Codes(second)).IsEqualTo("Duplicate");
        await Assert.That(await bench.TextAsync("SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'x'")).IsEqualTo("Failed/3");
    }

    private static List<ChildRunStart> ArmsOf(RunIds run, string parentScope, int count)
    {
        var arms = new List<ChildRunStart>(count);
        for (int index = 0; index < count; index++)
        {
            arms.Add(ChildRunStart.Arm(
                RunKey.From("t", "flow", 1, $"{parentScope}-arm-{index:D2}"), U(1_000_000 + (run.N * 100) + index), index, InvocationId.From(U(2_000_000 + (run.N * 100) + index)), "dep",
                "digest", "{\"s\":1}") with { Node = "first", EffectScope = "effect" });
        }

        return arms;
    }

    private static ChildRunStart Member(RunIds run, string scope, ChildCallId call, string key, int slot) =>
        ChildRunStart.Child(
            RunKey.From("t", "flow", 1, scope), U(3_000_000 + (run.N * 10) + slot), call, InvocationId.From(U(4_000_000 + (run.N * 10) + slot)), "dep",
            "digest", "{\"c\":1}", key)
            with { Node = "first", EffectScope = "effect" };

    private static ChildrenStart SetStart(RunIds run, int revision, VisitId wait, IReadOnlyList<ChildCallId> eligible, IReadOnlyList<ChildRunStart> members) => new()
    {
        Parent = run.Key,
        Generation = RunGeneration.From(1),
        Revision = RunRevision.From(revision),
        Composition = Composition.Children(wait, eligible),
        Node = "call",
        StateJson = "{\"s\":2}",
        Children = members,
    };
}
