// =============================================================================
// <copyright file="ShardedPumpStateTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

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
}
