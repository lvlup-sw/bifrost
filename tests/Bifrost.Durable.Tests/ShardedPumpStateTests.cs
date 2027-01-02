// =============================================================================
// <copyright file="ShardedPumpStateTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Threading.Channels;
using Bifrost.Durable.Allocation;

namespace Bifrost.Durable.Tests;

/// <summary>The sleep marks and the targeted wakes of the workers of a sharded pump.</summary>
public sealed class ShardedPumpStateTests
{
    /// <summary>
    /// A wake for one queued item takes the mark of a worker that has just found another item. The worker passes the wake
    /// on, so the queued item does not wait while another worker sleeps.
    /// </summary>
    /// <param name="wakeCameFirst">True when the wake took the mark before the worker did.</param>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task AWorkerThatFoundAnItemPassesAConsumedWakeToASleepingWorker(bool wakeCameFirst)
    {
        var state = new PostgresWorkDispatcher.ShardedPumpState(shardCount: 1, workerCount: 3) { SleepingWorkersMask = 0b011UL };
        long observed = state.WorkerWakes[1].PrepareWait();
        if (wakeCameFirst)
        {
            state.PulseWorkers(1);
        }

        state.LeaveSleep(0b001UL);

        await Assert.That(state.SleepingWorkersMask).IsEqualTo(wakeCameFirst ? 0UL : 0b010UL);
        await Assert.That(state.WorkerWakes[1].WaitAsync(observed).IsCompleted).IsEqualTo(wakeCameFirst);
    }

    /// <summary>When the target is already applied before the first check, the waiting pump exits immediately.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task WaitWhileShardNotClaiming_CompletionBeforeFirstCheck_ExitsImmediately()
    {
        var (state, waitState) = CreateTwoPumpTargetWaitState(budgetClaimed: 8, runApplied: 8, peerOutstanding: 0);
        long peerTicket = state.PumpWakes[1].PrepareWait();

        waitState.UpdateAcceptingState(CancellationToken.None, out bool targetCovered);
        var waitTask = PostgresWorkDispatcher.WaitWhileShardNotClaimingAsync(waitState, CancellationToken.None);

        await Assert.That(targetCovered).IsTrue();
        await Assert.That(waitState.AcceptingNewWork).IsFalse();
        await Assert.That(waitTask.IsCompleted).IsTrue();
        await Assert.That(await waitTask).IsFalse();
        await Assert.That(state.PumpWakes[1].WaitAsync(peerTicket).IsCompleted).IsTrue();
    }

    /// <summary>
    /// When a peer pump applies the final completion and pulses between the first check and PrepareWait,
    /// the pump refreshes its accepting state after PrepareWait and exits instead of stalling (#735).
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task WaitWhileShardNotClaiming_CompletionBetweenFirstCheckAndPrepareWait_ExitsWithoutStalling()
    {
        var (state, waitState) = CreateTwoPumpTargetWaitState(budgetClaimed: 8, runApplied: 7, peerOutstanding: 1);

        waitState.UpdateAcceptingState(CancellationToken.None, out bool targetCovered);
        await Assert.That(waitState.AcceptingNewWork).IsTrue();
        await Assert.That(targetCovered).IsTrue();

        Interlocked.Add(ref state.RunApplied, 1);
        Interlocked.Add(ref state.ShardOutstanding[1], -1);
        Interlocked.Add(ref state.TotalOutstandingLeases, -1);
        state.PulseOtherPumps(1);

        var waitTask = PostgresWorkDispatcher.WaitWhileShardNotClaimingAsync(waitState, CancellationToken.None);

        await Assert.That(state.RunApplied).IsEqualTo(8);
        await Assert.That(state.TotalOutstandingLeases).IsEqualTo(0);
        await Assert.That(state.ShardOutstanding[1]).IsEqualTo(0);
        await Assert.That(waitTask.IsCompleted).IsTrue();
        await Assert.That(await waitTask).IsFalse();
        await Assert.That(waitState.AcceptingNewWork).IsFalse();
        Console.WriteLine($"applied={state.RunApplied} leases={state.TotalOutstandingLeases} completed={waitTask.IsCompleted} accepting={waitState.AcceptingNewWork}");
    }

    /// <summary>When the final completion arrives after the pump enters its wait, the peer pulse wakes it cleanly.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task WaitWhileShardNotClaiming_CompletionAfterWaitStarts_WakesAndExitsOnNextCheck()
    {
        var (state, waitState) = CreateTwoPumpTargetWaitState(budgetClaimed: 8, runApplied: 7, peerOutstanding: 1);

        waitState.UpdateAcceptingState(CancellationToken.None, out bool targetCovered);
        await Assert.That(waitState.AcceptingNewWork).IsTrue();
        await Assert.That(targetCovered).IsTrue();

        var waitTask = PostgresWorkDispatcher.WaitWhileShardNotClaimingAsync(waitState, CancellationToken.None);
        await Assert.That(waitTask.IsCompleted).IsFalse();

        Interlocked.Add(ref state.RunApplied, 1);
        Interlocked.Add(ref state.ShardOutstanding[1], -1);
        Interlocked.Add(ref state.TotalOutstandingLeases, -1);
        state.PulseOtherPumps(1);

        bool shouldContinue = await waitTask.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(shouldContinue).IsTrue();

        waitState.UpdateAcceptingState(CancellationToken.None, out _);
        await Assert.That(waitState.AcceptingNewWork).IsFalse();
        await Assert.That(await PostgresWorkDispatcher.WaitWhileShardNotClaimingAsync(waitState, CancellationToken.None)).IsFalse();
    }

    /// <summary>When a peer refunds claimed budget before PrepareWait, the pump returns immediately to resume claiming.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task WaitWhileShardNotClaiming_BudgetRefundBeforeWaiting_ReturnsTrueImmediately()
    {
        var (state, waitState) = CreateTwoPumpTargetWaitState(budgetClaimed: 8, runApplied: 7, peerOutstanding: 1);

        waitState.UpdateAcceptingState(CancellationToken.None, out bool targetCovered);
        await Assert.That(waitState.AcceptingNewWork).IsTrue();
        await Assert.That(targetCovered).IsTrue();

        Interlocked.Add(ref state.BudgetClaimed, -1);
        state.PulseOtherPumps(1);

        var waitTask = PostgresWorkDispatcher.WaitWhileShardNotClaimingAsync(waitState, CancellationToken.None);

        await Assert.That(waitTask.IsCompleted).IsTrue();
        await Assert.That(await waitTask).IsTrue();
        await Assert.That(waitState.AcceptingNewWork).IsTrue();
    }

    /// <summary>
    /// When the target is reached before PrepareWait while a peer lease is still draining, the pump flips to draining
    /// mode (ignoring caller cancellation) and wakes once the peer releases the final lease.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task WaitWhileShardNotClaiming_TargetReachedWhileLeaseStillDraining_WaitsWithoutCancellationAndWakes()
    {
        var (state, waitState) = CreateTwoPumpTargetWaitState(budgetClaimed: 8, runApplied: 7, peerOutstanding: 1);
        using var callerCts = new CancellationTokenSource();

        waitState.UpdateAcceptingState(callerCts.Token, out _);
        Interlocked.Add(ref state.RunApplied, 1);
        await callerCts.CancelAsync();

        var waitTask = PostgresWorkDispatcher.WaitWhileShardNotClaimingAsync(waitState, callerCts.Token);
        await Assert.That(waitState.AcceptingNewWork).IsFalse();
        await Assert.That(waitTask.IsCompleted).IsFalse();

        Interlocked.Add(ref state.ShardOutstanding[1], -1);
        Interlocked.Add(ref state.TotalOutstandingLeases, -1);
        state.PulseOtherPumps(1);

        await Assert.That(await waitTask.WaitAsync(TimeSpan.FromSeconds(5))).IsTrue();
        await Assert.That(await PostgresWorkDispatcher.WaitWhileShardNotClaimingAsync(waitState, callerCts.Token)).IsFalse();
    }

    /// <summary>A peer pump pulse wakes an idle shard immediately instead of waiting out the poll delay.</summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task WaitForShardPumpOrDelay_PeerPulseInterruptsLongPollDelay()
    {
        var state = new PostgresWorkDispatcher.ShardedPumpState(shardCount: 2, workerCount: 1);
        long pumpTicket = state.PumpWakes[0].PrepareWait();

        var waitTask = PostgresWorkDispatcher.WaitForShardPumpOrDelayAsync(
            state.PumpWakes[0],
            pumpTicket,
            TimeSpan.FromMinutes(1),
            CancellationToken.None);
        await Assert.That(waitTask.IsCompleted).IsFalse();

        state.PulseOtherPumps(1);

        bool timedOut = await waitTask.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.That(timedOut).IsFalse();
    }

    private static (PostgresWorkDispatcher.ShardedPumpState State, PostgresWorkDispatcher.ShardNotClaimingWaitState WaitState)
        CreateTwoPumpTargetWaitState(long budgetClaimed, long runApplied, int peerOutstanding)
    {
        var state = new PostgresWorkDispatcher.ShardedPumpState(shardCount: 2, workerCount: 1)
        {
            BudgetClaimed = budgetClaimed,
            RunApplied = runApplied,
            TotalOutstandingLeases = peerOutstanding,
        };
        state.ShardOutstanding[1] = peerOutstanding;
        var channel = Channel.CreateUnbounded<AllocationCompletionItem>();
        var waitState = new PostgresWorkDispatcher.ShardNotClaimingWaitState(
            shardIndex: 0,
            state,
            channel.Reader,
            [],
            stopWhenDrained: false,
            expectedCompletions: 8);
        return (state, waitState);
    }
}
