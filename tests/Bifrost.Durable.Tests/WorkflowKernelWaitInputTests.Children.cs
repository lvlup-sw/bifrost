// =============================================================================
// <copyright file="WorkflowKernelWaitInputTests.Children.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Workflow.Kernel;
using static Bifrost.Durable.Workflow.Kernel.WorkflowKernel;

namespace Bifrost.Durable.Tests;

/// <summary>
/// PostgreSQL tests of the composition command of the kernel (DR-8): <see cref="WorkflowKernel.StartChildrenAsync"/>,
/// and the settled children and arms that <see cref="WorkflowKernel.ReadRunSnapshotAsync"/> returns to the parent.
/// </summary>
public sealed partial class WorkflowKernelWaitInputTests
{
    /// <summary>
    /// Settles arms or children the way a lane flush does: in one statement, each arm moves to <c>Succeeded</c> with its
    /// last checkpoint, and <c>kernel_side_records_v1</c> writes its settlement in the same commit.
    /// </summary>
    private const string SettleSql = """
        WITH settled AS (
            UPDATE bifrost_server.workflow_run AS wr
            SET status = 'Succeeded', revision = 2, updated_at = clock_timestamp()
            WHERE wr.scope = ANY($1)
            RETURNING wr.run_id, wr.scope
        ),
        checkpoints AS (
            INSERT INTO bifrost_server.workflow_checkpoint (run_id, revision, generation, node_key, state_envelope, loop_iterations, recorded_at)
            SELECT s.run_id, 2, 1, NULL, jsonb_build_object('arm', array_position($1, s.scope) - 1), '{}'::jsonb, clock_timestamp()
            FROM settled AS s
        )
        SELECT count(*)::text FROM settled
        """;

    /// <summary>
    /// A fork of 32 arms starts in one exchange: the parent waits at the fork, its pool place is free, and the barrier, the
    /// 32 runs and their start queue rows commit with it. The arms settle in one flush. The parent then gets one run-ready
    /// row, one snapshot holds all 32 arm states, and the join is applied one time. A second join of the same barrier is a
    /// duplicate.
    /// </summary>
    [Test]
    public async Task ForkOf32ArmsStartsInOneExchangeAndJoinsOnceFromOneSnapshot()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        VisitId barrier = VisitId.From(U(run.N + 50));
        var arms = new List<ChildRunStart>(32);
        var armScopes = new string[32];
        for (int index = 0; index < 32; index++)
        {
            armScopes[index] = $"x-arm-{index:D2}";
            arms.Add(ChildRunStart.Arm(
                RunKey.From("t", "flow", 1, armScopes[index]), U(500_000 + index), index, InvocationId.From(U(600_000 + index)), "dep", "digest", "{\"s\":1}")
                with { Node = "first", EffectScope = "effect" });
        }

        long before = bench.Exchanges.Exchanges;
        ChildrenStartResult started = await bench.Kernel.StartChildrenAsync(ForkStart(run, barrier, arms), CancellationToken.None);
        long startExchanges = bench.Exchanges.Exchanges - before;

        await Assert.That(started.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(startExchanges).IsEqualTo(1);
        await Assert.That(StartedOf(started).Started).IsEqualTo(32);
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision || '/' || current_node FROM bifrost_server.workflow_run WHERE scope = 'x')
                || ' slots=' || (SELECT count(*) FROM bifrost_server.workflow_slot)
                || ' barrier=' || (SELECT total_arms || '/' || remaining_arms || '/' || pool || '/' || join_node FROM bifrost_server.workflow_join_barrier)
                || ' arms=' || (SELECT count(*) FROM bifrost_server.workflow_run WHERE scope LIKE 'x-arm-%' AND status = 'Running' AND revision = 1)
                || ' queue=' || (SELECT count(*) FROM bifrost_server.workflow_queue WHERE scope LIKE 'x-arm-%' AND queue_kind = 0 AND pool = 'p1')
            """)).IsEqualTo("Waiting/2/fork slots=0 barrier=32/32/p1/join arms=32 queue=32");

        await Assert.That(await bench.TextAsync(SettleSql, (object)armScopes)).IsEqualTo("32");
        await bench.ExecuteAsync(
            """
            SELECT bifrost_server.kernel_side_records_v1(
                clock_timestamp(), o.ords, o.runs, o.ords, o.tenants, o.names, o.versions, o.scopes, o.gens, o.revs,
                o.ords, o.kinds, o.barriers, o.nulls, o.nulls, o.indexes, NULL, o.outcomes, NULL, NULL, NULL, NULL)
            FROM (
                SELECT array_agg(i ORDER BY i) AS ords, array_agg(wr.run_id ORDER BY i) AS runs, array_agg('t'::text ORDER BY i) AS tenants,
                       array_agg('flow'::text ORDER BY i) AS names, array_agg(1 ORDER BY i) AS versions, array_agg(wr.scope ORDER BY i) AS scopes,
                       array_agg(1::bigint ORDER BY i) AS gens, array_agg(1 ORDER BY i) AS revs, array_agg(3::smallint ORDER BY i) AS kinds,
                       array_agg($2::uuid ORDER BY i) AS barriers, array_agg(NULL::uuid ORDER BY i) AS nulls, array_agg(i ORDER BY i) AS indexes,
                       array_agg('Completed'::text ORDER BY i) AS outcomes
                FROM unnest($1::text[]) WITH ORDINALITY AS a(scope, pos)
                CROSS JOIN LATERAL (SELECT (a.pos - 1)::integer AS i) AS ix
                JOIN bifrost_server.workflow_run AS wr ON wr.scope = a.scope
            ) AS o
            """,
            armScopes,
            barrier.Value);

        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT remaining_arms::text FROM bifrost_server.workflow_join_barrier)
                || ' ready=' || (SELECT count(*) FROM bifrost_server.workflow_queue WHERE scope = 'x' AND queue_kind = 6 AND invocation_id = $1)
            """, barrier.Value)).IsEqualTo("0 ready=1");

        before = bench.Exchanges.Exchanges;
        RunSnapshot? snapshot = await bench.Kernel.ReadRunSnapshotAsync(run.Key, null, CancellationToken.None);
        long readExchanges = bench.Exchanges.Exchanges - before;

        await Assert.That(snapshot).IsNotNull();
        await Assert.That(readExchanges).IsEqualTo(1);
        await Assert.That(snapshot!.VisitKind).IsEqualTo(WaitKindFork);
        await Assert.That(snapshot.VisitStatus).IsEqualTo("Ready");
        await Assert.That(snapshot.Arms.Count).IsEqualTo(32);
        await Assert.That(string.Join(',', snapshot.Arms.Select(static arm => arm.ArmIndex + "=" + arm.Outcome + ":" + arm.StateJson!.Replace(" ", string.Empty, StringComparison.Ordinal))))
            .IsEqualTo(string.Join(',', Enumerable.Range(0, 32).Select(static index => index + "=Completed:{\"arm\":" + index + "}")));

        WaitProposal joined = new(RunRevision.From(snapshot.Revision), WaitSuccessor.Finish(RunEnd.Completed), "{\"joined\":32}");
        var first = await bench.Kernel.ApplyWaitInputsAsync([WaitInput.JoinWake(run.Key, barrier, joined)], new WaitInputBatchOptions(), CancellationToken.None);
        var second = await bench.Kernel.ApplyWaitInputsAsync([WaitInput.JoinWake(run.Key, barrier, joined)], new WaitInputBatchOptions(), CancellationToken.None);

        await Assert.That(Codes(first)).IsEqualTo("Applied");
        await Assert.That(Codes(second)).IsEqualTo("Duplicate");
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'x')
                || ' joined=' || (SELECT joined::text FROM bifrost_server.workflow_join_barrier)
                || ' queue=' || (SELECT count(*) FROM bifrost_server.workflow_queue WHERE scope = 'x')
            """)).IsEqualTo("Succeeded/3 joined=true queue=0");
    }

    /// <summary>
    /// The start of children checks the claim of the caller after its locks. Another lease is <c>Stale</c>, a held run with
    /// no wait is <c>Busy</c>, and a child whose key exists is <c>Conflict</c>; none of them writes. The start with the
    /// lease of the run commits the link with the pool of the parent, and the settlement of the child gives the parent a
    /// run-ready row and a snapshot that holds the child.
    /// </summary>
    [Test]
    public async Task StartOfChildrenWritesOnlyWithTheClaimAndTheSettledChildWakesTheParent()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        await bench.StartAsync("taken");
        ChildCallId call = ChildCallId.From(U(run.N + 60));
        ChildrenStart start = ChildStart(run, call, "child-x");

        ChildrenStartResult stale = await bench.Kernel.StartChildrenAsync(
            start with { Claim = new StepLeaseClaim(run.Claim.Work, LeaseId.From(U(run.N + 9))) }, CancellationToken.None);
        ChildrenStartResult busy;
        await using (await bench.HoldAsync("SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'x' FOR NO KEY UPDATE"))
        {
            busy = await bench.Kernel.StartChildrenAsync(start with { WaitForLock = false }, CancellationToken.None);
        }

        ChildrenStartResult conflict = await bench.Kernel.StartChildrenAsync(ChildStart(run, call, "taken"), CancellationToken.None);

        await Assert.That(stale.Code).IsEqualTo(WaitInputCode.Stale);
        await Assert.That(busy.Code).IsEqualTo(WaitInputCode.Busy);
        await Assert.That(conflict.Code).IsEqualTo(WaitInputCode.Conflict);
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'x')
                || ' links=' || (SELECT count(*) FROM bifrost_server.workflow_child_link)
                || ' runs=' || (SELECT count(*) FROM bifrost_server.workflow_run)
                || ' slots=' || (SELECT count(*) FROM bifrost_server.workflow_slot)
            """)).IsEqualTo("Running/1 links=0 runs=2 slots=2");

        ChildrenStartResult applied = await bench.Kernel.StartChildrenAsync(start, CancellationToken.None);

        await Assert.That(applied.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(await bench.TextAsync("""
            SELECT (SELECT status || '/' || revision || '/' || current_node FROM bifrost_server.workflow_run WHERE scope = 'x')
                || ' link=' || (SELECT parent_pool || '/' || parent_revision || '/' || child_scope FROM bifrost_server.workflow_child_link)
                || ' child=' || (SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'child-x')
                || ' queue=' || (SELECT queue_kind || '/' || pool FROM bifrost_server.workflow_queue WHERE scope = 'child-x')
            """)).IsEqualTo("Waiting/2/call link=p1/2/child-x child=Running/1 queue=0/p1");

        await Assert.That(await bench.TextAsync(SettleSql, (object)new[] { "child-x" })).IsEqualTo("1");
        await bench.ExecuteAsync(
            """
            SELECT bifrost_server.kernel_side_records_v1(
                clock_timestamp(), ARRAY[0], ARRAY[wr.run_id], ARRAY[0], ARRAY['t'], ARRAY['flow'], ARRAY[1], ARRAY['child-x'], ARRAY[1::bigint], ARRAY[1],
                ARRAY[0], ARRAY[2::smallint], ARRAY[$1::uuid], ARRAY[NULL::uuid], ARRAY[NULL::uuid], ARRAY[NULL::integer], NULL,
                ARRAY['Completed'], NULL, NULL, NULL, NULL)
            FROM bifrost_server.workflow_run AS wr WHERE wr.scope = 'child-x'
            """,
            call.Value);

        RunSnapshot? snapshot = await bench.Kernel.ReadRunSnapshotAsync(run.Key, null, CancellationToken.None);

        await Assert.That(await bench.TextAsync(
            "SELECT queue_kind || '/' || invocation_id FROM bifrost_server.workflow_queue WHERE scope = 'x'")).IsEqualTo($"6/{call.Value:D}");
        await Assert.That(snapshot).IsNotNull();
        await Assert.That(snapshot!.VisitKind).IsEqualTo(WaitKindChildren);
        await Assert.That(snapshot.Children.Count).IsEqualTo(1);
        await Assert.That(snapshot.Children[0].Call).IsEqualTo(call);
        await Assert.That(snapshot.Children[0].Outcome).IsEqualTo("Completed");
        await Assert.That(snapshot.Children[0].StateJson!.Replace(" ", string.Empty, StringComparison.Ordinal)).IsEqualTo("{\"arm\":0}");
        await Assert.That(snapshot.Arms.Count).IsEqualTo(0);
    }

    /// <summary>
    /// A command that no caller can mean does not reach the store: an arm in a start of children, a child of another
    /// tenant, and a start with no child.
    /// </summary>
    [Test]
    public async Task StartOfChildrenRefusesACommandThatNoCallerCanMean()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("x");
        ChildCallId call = ChildCallId.From(U(run.N + 60));
        ChildrenStart start = ChildStart(run, call, "child-x");
        ChildRunStart arm = ChildRunStart.Arm(RunKey.From("t", "flow", 1, "arm"), U(9), 0, InvocationId.From(U(10)), "dep", "digest", "{}");
        ChildRunStart foreign = ChildRunStart.Child(RunKey.From("other", "flow", 1, "c"), U(11), call, InvocationId.From(U(12)), "dep", "digest", "{}");

        await Assert.That(async () => await bench.Kernel.StartChildrenAsync(start with { Children = [arm] }, CancellationToken.None)).Throws<ArgumentException>();
        await Assert.That(async () => await bench.Kernel.StartChildrenAsync(start with { Children = [foreign] }, CancellationToken.None)).Throws<ArgumentException>();
        await Assert.That(async () => await bench.Kernel.StartChildrenAsync(start with { Children = [] }, CancellationToken.None)).Throws<ArgumentException>();
        await Assert.That(() => ChildRunStart.Arm(RunKey.From("t", "flow", 1, "arm"), U(9), -1, InvocationId.From(U(10)), "dep", "digest", "{}"))
            .Throws<ArgumentOutOfRangeException>();
        ChildrenStartResult invalid = await bench.Kernel.StartChildrenAsync(start with { StateJson = "{\"v\":\"\\u0000\"}" }, CancellationToken.None);
        await Assert.That(invalid.Code).IsEqualTo(WaitInputCode.Invalid);
        await Assert.That(await bench.TextAsync("SELECT status || '/' || revision FROM bifrost_server.workflow_run WHERE scope = 'x'")).IsEqualTo("Running/1");
    }

    private static ChildrenStart ForkStart(RunIds run, VisitId barrier, IReadOnlyList<ChildRunStart> arms) => new()
    {
        Parent = run.Key,
        Generation = RunGeneration.From(1),
        Revision = RunRevision.From(1),
        Claim = run.Claim,
        Composition = Composition.Fork(barrier, "join"),
        Node = "fork",
        StateJson = "{\"s\":2}",
        Children = arms,
    };

    private static ChildrenStart ChildStart(RunIds run, ChildCallId call, string childScope) => new()
    {
        Parent = run.Key,
        Generation = RunGeneration.From(1),
        Revision = RunRevision.From(1),
        Claim = run.Claim,
        Composition = Composition.Children(VisitId.From(call.Value)),
        Node = "call",
        StateJson = "{\"s\":2}",
        Children =
        [
            ChildRunStart.Child(RunKey.From("t", "flow", 1, childScope), U(run.N + 61), call, InvocationId.From(U(run.N + 62)), "dep", "digest", "{\"c\":1}")
                with { Node = "first", EffectScope = "effect" },
        ],
    };

    private static StartedChildren StartedOf(ChildrenStartResult result) => result.Match(
        applied: static data => data,
        stale: _ => Unexpected<StartedChildren>(result.Code),
        busy: _ => Unexpected<StartedChildren>(result.Code),
        conflict: _ => Unexpected<StartedChildren>(result.Code),
        notFound: _ => Unexpected<StartedChildren>(result.Code),
        superseded: _ => Unexpected<StartedChildren>(result.Code),
        terminal: _ => Unexpected<StartedChildren>(result.Code),
        invalid: _ => Unexpected<StartedChildren>(result.Code));
}
