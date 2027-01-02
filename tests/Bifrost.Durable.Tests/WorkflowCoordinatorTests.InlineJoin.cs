// =============================================================================
// <copyright file="WorkflowCoordinatorTests.InlineJoin.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Workflow.Kernel;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>The real finish lane commits all arm outcomes once and immediately resumes the exact parent visit.</summary>
    /// <param name="width">The number of arms in the single-pool fork.</param>
    /// <returns>A task that completes after the persisted checks.</returns>
    [Test]
    [Arguments(4)]
    [Arguments(8)]
    public async Task SinglePoolFinalArmFoldsIntoParentJoinWithZeroRunReadyQueueRows(int width)
    {
        await using var bench = await CompositionBench.StartAsync(this);
        var ct = bench.Token;
        int polls = 0;
        int handoffs = 0;
        bench.Kernel.BeforeDueWaitItemProbe = due =>
        {
            if (due.QueueKind == WorkflowKernel.QueueKindRunReady)
            {
                Interlocked.Increment(ref polls);
            }
        };
        bench.Kernel.BeforeInlineJoinProbe = _ => Interlocked.Increment(ref handoffs);
        var run = await bench.StartAsync($"inline-fork-{width}", 1, ct);
        await Assert.That(await bench.FinalStateAsync(run.Receipt.Scope, ct)).IsEqualTo((2 * width) + 1);
        string? facts = await bench.TextAsync(
            """
            SELECT (SELECT b.remaining_arms || '/' || b.joined::text || '/' || (b.inline_claim_until IS NOT NULL)::text
                    FROM bifrost_server.workflow_join_barrier AS b WHERE b.tenant = $1)
                || ' arms=' || (SELECT count(DISTINCT a.arm_index) FROM bifrost_server.workflow_arm_outcome AS a
                                JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = a.barrier_id WHERE b.tenant = $1)
                || ' joins=' || (SELECT count(*) FROM bifrost_server.workflow_checkpoint AS c
                                 JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id = c.run_id
                                 WHERE b.tenant = $1 AND c.revision > b.parent_revision)
                || ' ready=' || (SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND queue_kind = 6)
                || ' leases=' || (SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND lease_id IS NOT NULL)
            """,
            ct);
        await Assert.That(facts).IsEqualTo($"0/true/true arms={width} joins=1 ready=0 leases=0");
        await Assert.That(Volatile.Read(ref handoffs)).IsEqualTo(1);
        await Assert.That(Volatile.Read(ref polls)).IsEqualTo(0);
    }

    /// <summary>A lost handoff leaves the exact visit recoverable. Expiry lets one sweep complete it without repeating an arm.</summary>
    /// <returns>A task that completes after recovery.</returns>
    [Test]
    public async Task LostFinalArmHandoffRecoversTheOriginalJoinAfterItsClaimExpires()
    {
        await using var bench = await CompositionBench.StartAsync(this);
        var ct = bench.Token;
        var lost = new TaskCompletionSource<Guid>(TaskCreationOptions.RunContinuationsAsynchronously);
        bench.Kernel.BeforeInlineJoinProbe = claim =>
        {
            lost.TrySetResult(claim.Barrier);
            throw new IOException("lost the committed arm reply");
        };
        var run = await bench.StartAsync("inline-fork-4", 1, ct);
        Guid barrier = await lost.Task.WaitAsync(ct);
        string? held = await bench.TextAsync(
            """
            SELECT b.barrier_id || '/' || b.remaining_arms || '/' || b.joined::text
            FROM bifrost_server.workflow_join_barrier AS b
            WHERE b.tenant = $1 AND b.inline_claim_until > clock_timestamp()
              AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS q WHERE q.tenant = b.tenant AND q.queue_kind = 6)
            """,
            ct);
        await Assert.That(held).IsEqualTo($"{barrier:D}/0/false");
        string? expired = await bench.TextAsync(
            """
            UPDATE bifrost_server.workflow_join_barrier SET inline_claim_until = clock_timestamp()
            WHERE tenant = $1 AND NOT joined AND inline_claim_until IS NOT NULL
            RETURNING barrier_id::text
            """,
            ct);
        await Assert.That(expired).IsEqualTo(barrier.ToString("D"));
        bench.Kernel.HintParentWake();
        await Assert.That(await bench.FinalStateAsync(run.Receipt.Scope, ct)).IsEqualTo(9);
        string? recovered = await bench.TextAsync(
            """
            SELECT b.barrier_id || '/' || b.joined::text || '/' || (b.inline_claim_until IS NULL)::text || '/' ||
                (SELECT count(*) FROM bifrost_server.workflow_arm_outcome AS a WHERE a.barrier_id = b.barrier_id)
            FROM bifrost_server.workflow_join_barrier AS b
            WHERE b.tenant = $1
            """,
            ct);
        await Assert.That(recovered).IsEqualTo($"{barrier:D}/true/true/4");
    }
}
