// =============================================================================
// <copyright file="WorkflowKernelWaitInputTests.FixtureGate.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using Bifrost.Postgres;
using Bifrost.Tests.Shared;
using static Bifrost.Durable.Workflow.Kernel.WorkflowKernel;

namespace Bifrost.Durable.Tests;

/// <summary>The lock-wait case of <see cref="RunGatedFixtureWrite"/>, which writes the wait rows and queue rows of a run for a test.</summary>
public sealed partial class WorkflowKernelWaitInputTests
{
    private const string DueSleeps = """
        SELECT count(*)::text
        FROM bifrost_server.workflow_timer AS t
        JOIN bifrost_server.workflow_queue AS q ON q.invocation_id = t.timer_id AND q.queue_kind = 2
        WHERE t.scope = 'gate' AND t.due_at < clock_timestamp() AND q.not_before = t.due_at
        """;

    private const string LaterSleepsOfTheOtherRun = """
        SELECT count(*)::text
        FROM bifrost_server.workflow_timer AS t
        JOIN bifrost_server.workflow_queue AS q ON q.invocation_id = t.timer_id AND q.queue_kind = 2
        WHERE t.scope = 'other' AND t.due_at > clock_timestamp() AND q.not_before > clock_timestamp()
        """;

    /// <summary>
    /// The fixture write waits for a generation row and for a run row that another session holds. While it waits, it
    /// holds no timer row and no queue row: a third session writes both rows of the run and does not wait. After the
    /// holder ends, the write makes the sleep due with its queue row.
    /// </summary>
    /// <remarks>
    /// A write that does not take the held row is never seen blocked, so the case fails. The fixture statement from before
    /// the owner was such a write. A write that takes a timer row or a queue row before it waits makes the third session
    /// wait, so the case fails too.
    /// </remarks>
    /// <param name="holderSql">The lock of the holder session.</param>
    /// <param name="blockedStatement">A part of the statement of the owner that waits for that lock.</param>
    [Test]
    [Arguments("SELECT 1 FROM bifrost_allocation.generation WHERE tenant = 't' FOR UPDATE", "bifrost_allocation.generation AS g")]
    [Arguments("SELECT 1 FROM bifrost_server.workflow_run WHERE tenant = 't' FOR NO KEY UPDATE", "bifrost_server.workflow_run AS wr")]
    public async Task FixtureWriteWaitsForTheRunGateAndHoldsNoWaitRowWhileItWaits(string holderSql, string blockedStatement)
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("gate");
        WaitRegistrationResult registered = await bench.Kernel.RegisterWaitAsync(
            bench.Registration(run, WaitTarget.Sleep(VisitId.From(U(run.N + 5)), WaitDeadline.After(TimeSpan.FromHours(1))), "nap"),
            CancellationToken.None);
        await Assert.That(registered.Code).IsEqualTo(WaitInputCode.Applied);
        await Assert.That(await bench.TextAsync(DueSleeps)).IsEqualTo("0");

        LockInterleavingResult result = await LockWaitHarness.InterleaveAsync(new LockInterleavingCase
        {
            Name = "run-gated fixture write behind " + blockedStatement,
            ConnectionString = bench.ConnectionString,
            HolderSql = holderSql,
            First = MakeDueAsync,
            FirstStatement = blockedStatement,
            Second = WriteBothRowsAsync,
            SecondStatement = null,
        });

        await Assert.That(result.Deadlocked).IsFalse().Because(result.ToString());
        await Assert.That(result.SecondFault).IsNull().Because(result.ToString());
        await Assert.That(result.Second).IsEqualTo("written");
        await Assert.That(result.FirstFault).IsNull().Because(result.ToString());
        await Assert.That(result.First).IsEqualTo("1").Because("the write counts the queue row of the sleep that it made due");
        await Assert.That(await bench.TextAsync(DueSleeps)).IsEqualTo("1");

        async Task<string> MakeDueAsync(CancellationToken token)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(bench.ConnectionString, token);
            int due = await RunGatedFixtureWrite.MakeWaitsDueAsync(connectionScope.Connection, "t", cancellationToken: token);
            return due.ToString(CultureInfo.InvariantCulture);
        }

        async Task<string> WriteBothRowsAsync(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            await bench.ExecuteAsync("UPDATE bifrost_server.workflow_timer SET due_at = due_at + interval '1 hour' WHERE scope = 'gate'");
            await bench.ExecuteAsync("UPDATE bifrost_server.workflow_queue SET not_before = not_before + interval '1 hour' WHERE scope = 'gate'");
            return "written";
        }
    }

    /// <summary>
    /// A write of the scope of one run leaves the open sleep of another run of the same tenant as it is. The transaction
    /// does not hold that run.
    /// </summary>
    [Test]
    public async Task FixtureWriteOfOneRunLeavesTheOtherRunOfTheTenant()
    {
        await using var bench = await Bench.CreateAsync();
        foreach (string scope in new[] { "gate", "other" })
        {
            RunIds run = await bench.StartAsync(scope);
            WaitRegistrationResult registered = await bench.Kernel.RegisterWaitAsync(
                bench.Registration(run, WaitTarget.Sleep(VisitId.From(U(run.N + 5)), WaitDeadline.After(TimeSpan.FromHours(1))), "nap"),
                CancellationToken.None);
            await Assert.That(registered.Code).IsEqualTo(WaitInputCode.Applied);
        }

        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(bench.ConnectionString);
        int due = await RunGatedFixtureWrite.MakeWaitsDueAsync(connectionScope.Connection, "t", "gate");

        await Assert.That(due).IsEqualTo(1);
        await Assert.That(await bench.TextAsync(DueSleeps)).IsEqualTo("1");
        await Assert.That(await bench.TextAsync(LaterSleepsOfTheOtherRun)).IsEqualTo("1");
    }
}
