// =============================================================================
// <copyright file="WorkflowKernelWaitInputTests.LeaseLockWait.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Tests.Shared;
using static Bifrost.Durable.Workflow.Kernel.WorkflowKernel;

namespace Bifrost.Durable.Tests;

/// <summary>The lock-wait case of the wait registration of the embedded host, which holds a kernel step lease (task 3.6).</summary>
public sealed partial class WorkflowKernelWaitInputTests
{
    private const string LeaseWaitFacts = """
        SELECT (SELECT status || '/' || revision || '/' || COALESCE(current_node, '') || '/' || COALESCE(lease_id::text, '')
                FROM bifrost_server.workflow_run WHERE scope = 'lw')
            || ' ' || (SELECT count(*) FROM bifrost_server.workflow_approval)
            || ' ' || (SELECT count(*) FROM bifrost_server.workflow_checkpoint)
        """;

    /// <summary>
    /// The embedded host enters a wait with the kernel step lease of the run. The lease ends while the registration waits
    /// for the run row, so the registration is Stale and writes nothing. The broken control reads the clock before the
    /// lock: it registers the approval after the lease ended.
    /// </summary>
    /// <param name="clockBeforeTheLock">True for the broken control.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task KernelLeaseThatEndsWhileTheEmbeddedWaitRegistrationWaitsGivesStaleAndNoWrite(bool clockBeforeTheLock)
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("lw");
        await bench.ExecuteAsync(
            "UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() + interval '3 seconds' WHERE scope = 'lw'");
        if (clockBeforeTheLock)
        {
            string definition = await bench.TextAsync("SELECT pg_get_functiondef('bifrost_server.kernel_leave_step_v1'::regproc)");
            const string sample = "    v_now := clock_timestamp();\n";
            const string start = "BEGIN\n    IF NOT pg_input_is_valid";
            if (!definition.Contains(sample, StringComparison.Ordinal) || !definition.Contains(start, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("The function text changed, so the control proves nothing.");
            }

            await bench.ExecuteAsync(definition.Replace(sample, string.Empty, StringComparison.Ordinal)
                .Replace(start, "BEGIN\n" + sample + "    IF NOT pg_input_is_valid", StringComparison.Ordinal));
        }

        string before = await bench.TextAsync(LeaseWaitFacts);
        var registration = bench.Registration(run, WaitTarget.Approval(VisitId.From(U(run.N + 5)), wakeToken: null), "approve");
        var result = await LockWaitHarness.RunAsync(new LockWaitCase<WaitInputCode>
        {
            Name = clockBeforeTheLock
                ? "embedded wait registration, kernel lease, clock read before the lock"
                : "embedded wait registration, kernel lease",
            ConnectionString = bench.ConnectionString,
            HolderSql = "SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'lw' FOR NO KEY UPDATE",
            LeaseExpirySql = "SELECT lease_expires_at FROM bifrost_server.workflow_run WHERE scope = 'lw'",
            BlockedStatement = "register_waits_batch_v1",
            Write = async token => (await bench.Kernel.RegisterWaitAsync(registration, token)).Code,
        });

        await Assert.That(result.BlockObservedAt).IsLessThan(result.LeaseExpiry);
        await Assert.That(result.ExpiryPassedAt).IsGreaterThan(result.LeaseExpiry);
        if (clockBeforeTheLock)
        {
            await Assert.That(result.RequireOutcome()).IsEqualTo(WaitInputCode.Applied).Because("a clock read before the lock registers the wait after the lease ended");
            await Assert.That(await bench.TextAsync(LeaseWaitFacts)).IsNotEqualTo(before);
        }
        else
        {
            await Assert.That(result.RequireOutcome()).IsEqualTo(WaitInputCode.Stale);
            await Assert.That(await bench.TextAsync(LeaseWaitFacts)).IsEqualTo(before);
        }
    }

    /// <summary>
    /// A rollback step commits through <c>commit_transition_v1</c> with the kernel step lease of the failed step. The
    /// lease ends while the call waits for the run row, so the call is Stale and writes nothing. The broken control reads
    /// the clock before the lock: it commits the step after the lease ended.
    /// </summary>
    /// <param name="clockBeforeTheLock">True for the broken control.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task KernelLeaseThatEndsWhileARollbackStepWaitsGivesStaleAndNoWrite(bool clockBeforeTheLock)
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("lw");
        await bench.ExecuteAsync(
            "UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() + interval '3 seconds' WHERE scope = 'lw'");
        if (clockBeforeTheLock)
        {
            string definition = await bench.TextAsync("SELECT pg_get_functiondef('bifrost_server.commit_transition_v1'::regproc)");
            const string sample = "    v_now := clock_timestamp();\n";
            const string start = "BEGIN\n    IF p_recovery_installation IS NOT NULL";
            if (!definition.Contains(sample, StringComparison.Ordinal) || !definition.Contains(start, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("The function text changed, so the control proves nothing.");
            }

            await bench.ExecuteAsync(definition.Replace(sample, string.Empty, StringComparison.Ordinal)
                .Replace(start, "BEGIN\n" + sample + "    IF p_recovery_installation IS NOT NULL", StringComparison.Ordinal));
        }

        string before = await bench.TextAsync(LeaseWaitFacts);
        var commit = new TransitionCommit
        {
            Run = run.Key,
            Generation = RunGeneration.From(1),
            Revision = RunRevision.From(1),
            Claim = run.Claim,
            Status = "Failed",
            StateJson = "{\"s\":3}",
            Rollback = new RollbackRecord(U(run.N + 7), null, "unhandled-step-failure", "Failed", null, null, 0, Completed: true),
        };
        var result = await LockWaitHarness.RunAsync(new LockWaitCase<WaitInputCode>
        {
            Name = clockBeforeTheLock
                ? "embedded rollback step, kernel lease, clock read before the lock"
                : "embedded rollback step, kernel lease",
            ConnectionString = bench.ConnectionString,
            HolderSql = "SELECT 1 FROM bifrost_server.workflow_run WHERE scope = 'lw' FOR NO KEY UPDATE",
            LeaseExpirySql = "SELECT lease_expires_at FROM bifrost_server.workflow_run WHERE scope = 'lw'",
            BlockedStatement = "commit_transition_v1",
            Write = async token => (await bench.Kernel.CommitTransitionAsync(commit, token)).Code,
        });

        await Assert.That(result.BlockObservedAt).IsLessThan(result.LeaseExpiry);
        await Assert.That(result.ExpiryPassedAt).IsGreaterThan(result.LeaseExpiry);
        if (clockBeforeTheLock)
        {
            await Assert.That(result.RequireOutcome()).IsEqualTo(WaitInputCode.Applied).Because("a clock read before the lock commits the step after the lease ended");
            await Assert.That(await bench.TextAsync(LeaseWaitFacts)).IsNotEqualTo(before);
        }
        else
        {
            await Assert.That(result.RequireOutcome()).IsEqualTo(WaitInputCode.Stale);
            await Assert.That(await bench.TextAsync(LeaseWaitFacts)).IsEqualTo(before);
        }
    }
}
