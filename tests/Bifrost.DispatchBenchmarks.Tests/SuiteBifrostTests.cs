// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Diagnostics;

using PostgresDispatchBench;

namespace Bifrost.DispatchBenchmarks.Tests;

/// <summary>The rules for open work of both Bifrost drivers. The cells run the queries on a real server.</summary>
[NotInParallel]
public sealed class SuiteBifrostTests
{
    /// <summary>A slot that comes back only when its lease of 0.4 s ends fails a cell, and not a cell that killed its worker.</summary>
    [Test]
    [Arguments(false, 0.2)]
    [Arguments(true, 0.8)]
    public async Task ASlotThatStaysOpenFailsAtTheLimit(bool killed, double limitS)
    {
        long start = Stopwatch.GetTimestamp();
        await Assert.That(() => WaitAsync(killed, () => true)).Throws<InvalidOperationException>()
            .WithMessage("Census of open work failed with 1 differences. First: (execution slot, 2): expected 0, observed 1.");
        await Assert.That(Stopwatch.GetElapsedTime(start).TotalSeconds).IsBetween(limitS, limitS + 0.3);

        start = Stopwatch.GetTimestamp();
        Task freed = WaitAsync(killed, () => Stopwatch.GetElapsedTime(start).TotalSeconds < 0.4);
        await freed.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        await Assert.That(freed.IsCompletedSuccessfully).IsEqualTo(killed);
    }

    [Test]
    public async Task TheListTakesTheOpenWorkOfOneArm()
    {
        string sql = SuiteBifrost.OpenWork(("dead envelope", "SELECT 7"), ("other", "SELECT 8"));
        await Assert.That(sql).Contains("UNION ALL SELECT 'dead envelope', (SELECT 7) UNION ALL SELECT 'other', (SELECT 8) ) AS work");
    }

    private static Task WaitAsync(bool killed, Func<bool> open) =>
        SuiteBifrost.CheckNothingIsOpenAsync(() => Task.FromResult<List<(string, long)>>(open() ? [("execution slot", 2)] : []), 0.4, killed, 5);
}
