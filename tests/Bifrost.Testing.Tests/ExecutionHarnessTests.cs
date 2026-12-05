// -----------------------------------------------------------------------
// <copyright file="ExecutionHarnessTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using Strategos.Execution;

using TUnit.Core;

namespace Strategos.Testing.Tests;

/// <summary>Verifies the deterministic test harness controls.</summary>
public class ExecutionHarnessTests
{
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(10);

    /// <summary>Checks delivery ordering and replay identity.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CanRedeliverAnOriginalMessageOutOfOrder()
    {
        var transport = new ControlledDelivery<string>();
        var first = transport.Send("first");
        var second = transport.Send("second");
        transport.Redeliver(first);

        var delivered = transport.Take(1);
        var duplicate = transport.Take(1);
        var original = transport.Take();

        await Assert.That(delivered).IsEqualTo(second);
        await Assert.That(duplicate).IsEqualTo(first);
        await Assert.That(duplicate).IsEqualTo(original);
        await Assert.That(transport.Count).IsEqualTo(0);
    }

    /// <summary>Replays a receipt after the original commit response is lost.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task RedeliversTheSameReceiptAfterHostReplacement()
    {
        var harness = new ExecutionHarness(Start);
        var transport = new ControlledDelivery<string>();
        var committedReceipts = new Dictionary<long, int>();
        var original = transport.Send("visit");
        var checkpoint = new TransactionCheckpoint(ExecutionTransaction.Admit, TransactionMoment.AfterCommit, original.Body);
        var barrier = harness.StopAt(checkpoint);
        var firstHost = StartHost();

        var originalResponse = firstHost(transport.Take());
        await barrier.Reached.WaitAsync(TestTimeout);
        barrier.Interrupt();
        try
        {
            await originalResponse.WaitAsync(TestTimeout);
            throw new InvalidOperationException("The commit response should have been interrupted.");
        }
        catch (CheckpointInterruptedException interruption)
        {
            await Assert.That(interruption.Checkpoint).IsEqualTo(checkpoint);
        }

        var replacementHost = StartHost();
        transport.Redeliver(original);
        var recoveredReceipt = await replacementHost(transport.Take()).WaitAsync(TestTimeout);

        await Assert.That(committedReceipts.Count).IsEqualTo(1);
        await Assert.That(recoveredReceipt).IsEqualTo(committedReceipts[original.Id]);

        Func<TestDelivery<string>, Task<int>> StartHost()
        {
            return async delivery =>
            {
                if (!committedReceipts.TryGetValue(delivery.Id, out int receipt))
                {
                    receipt = committedReceipts.Count + 1;
                    committedReceipts.Add(delivery.Id, receipt);
                }

                await harness.ReachAsync(checkpoint);
                return receipt;
            };
        }
    }

    /// <summary>Uses the manual clock and barrier to resume an expired attempt after replacement.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CanReleaseAStaleAttemptAfterItsLeaseHasBeenReplaced()
    {
        var harness = new ExecutionHarness(Start);
        var checkpoint = new TransactionCheckpoint(
            ExecutionTransaction.Outcome, TransactionMoment.BeforeCommit, "awaited-visit");
        var barrier = harness.StopAt(checkpoint);
        var leaseDuration = TimeSpan.FromMinutes(1);
        var initialLeaseExpiry = harness.Clock.GetUtcNow().Add(leaseDuration);
        long activeLease = 1;
        long? committedLease = null;
        var pendingFinish = TryFinishAsync(activeLease, initialLeaseExpiry);

        await barrier.Reached.WaitAsync(TestTimeout);
        harness.Clock.Advance(leaseDuration);
        long replacementLease = ++activeLease;
        var replacementExpiry = harness.Clock.GetUtcNow().Add(leaseDuration);
        var replacementFinished = await TryFinishAsync(replacementLease, replacementExpiry).WaitAsync(TestTimeout);
        barrier.Continue();

        await Assert.That(replacementFinished).IsTrue();
        await Assert.That(await pendingFinish.WaitAsync(TestTimeout)).IsFalse();
        await Assert.That(committedLease).IsEqualTo(replacementLease);

        async Task<bool> TryFinishAsync(long lease, DateTimeOffset expiresAt)
        {
            await harness.ReachAsync(checkpoint);
            if (lease != activeLease || harness.Clock.GetUtcNow() >= expiresAt || committedLease is not null)
            {
                return false;
            }

            committedLease = lease;
            return true;
        }
    }

    /// <summary>Matches the same transaction, invocation and staged write before interrupting.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task SelectsOnlyTheNamedStagedWrite()
    {
        var harness = new ExecutionHarness(Start);
        var checkpoint = new TransactionCheckpoint(ExecutionTransaction.Admit, TransactionMoment.AfterWrite, "visit", "receipt");
        var barrier = harness.StopAt(checkpoint);

        await harness.ReachAsync(checkpoint with { InvocationId = "other-visit" }).AsTask().WaitAsync(TestTimeout);
        await harness.ReachAsync(checkpoint with { Write = "other-write" }).AsTask().WaitAsync(TestTimeout);
        await Assert.That(barrier.Reached.IsCompleted).IsFalse();

        var pending = harness.ReachAsync(checkpoint).AsTask();
        await barrier.Reached.WaitAsync(TestTimeout);
        barrier.Continue();
        await pending.WaitAsync(TestTimeout);
        await harness.ReachAsync(checkpoint).AsTask().WaitAsync(TestTimeout);
    }

    /// <summary>Stops execution on both sides of the selected commit.</summary>
    /// <param name="transaction">The transaction under test.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(ExecutionTransaction.Request)]
    [Arguments(ExecutionTransaction.Admit)]
    [Arguments(ExecutionTransaction.Outcome)]
    [Arguments(ExecutionTransaction.Resume)]
    public async Task CanInterruptBeforeAndAfterCommit(ExecutionTransaction transaction)
    {
        await VerifyInterruptionAsync(TransactionMoment.BeforeBegin, expectedWrites: 0);
        await VerifyInterruptionAsync(TransactionMoment.BeforeCommit, expectedWrites: 0);
        await VerifyInterruptionAsync(TransactionMoment.AfterCommit, expectedWrites: 1);

        async Task VerifyInterruptionAsync(TransactionMoment moment, int expectedWrites)
        {
            var harness = new ExecutionHarness(Start);
            var checkpoint = new TransactionCheckpoint(transaction, moment, "pending-visit");
            var barrier = harness.StopAt(checkpoint);
            int committedWrites = 0;
            var pendingWrite = WriteAsync();

            await barrier.Reached.WaitAsync(TestTimeout);
            barrier.Interrupt();
            try
            {
                await pendingWrite.WaitAsync(TestTimeout);
                throw new InvalidOperationException("The execution should have been interrupted.");
            }
            catch (CheckpointInterruptedException interruption)
            {
                await Assert.That(interruption.Checkpoint).IsEqualTo(checkpoint);
            }

            await Assert.That(committedWrites).IsEqualTo(expectedWrites);

            async Task WriteAsync()
            {
                await harness.ReachAsync(checkpoint with { Moment = TransactionMoment.BeforeBegin });
                await harness.ReachAsync(checkpoint with { Moment = TransactionMoment.BeforeCommit });
                committedWrites++;
                await harness.ReachAsync(checkpoint with { Moment = TransactionMoment.AfterCommit });
            }
        }
    }
}
