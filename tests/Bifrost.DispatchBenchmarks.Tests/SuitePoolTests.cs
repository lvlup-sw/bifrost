// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Globalization;
using System.Text.RegularExpressions;

using PostgresDispatchBench;

namespace Bifrost.DispatchBenchmarks.Tests;

/// <summary>The connections of the cells that fill the store. The smoke profile has fewer trials and runs, so only the full profile can show that they do not fit.</summary>
public sealed partial class SuitePoolTests
{
    /// <summary>PostgreSQL keeps these for a superuser.</summary>
    private const int Reserved = 3;

    [Test]
    public async Task EachCellThatKillsAWorkerFitsInTheStoreAtFullSize()
    {
        BenchProfile standard = BenchProfile.Load(Harness.PathOf("profile.json"));
        int has = int.Parse(MaxConnections().Match(await File.ReadAllTextAsync(Harness.PathOf("compare.py"))).Groups[1].Value, CultureInfo.InvariantCulture) - Reserved;
        int workers = standard.Int("workloads.crash-takeover.trials") + 1;
        await Assert.That(workers).IsEqualTo(6);
        await Assert.That(SuitePool.Needed(standard, pools: 1, killedWorkers: workers)).IsLessThanOrEqualTo(has);
        await Assert.That(SuitePool.Needed(standard, pools: 2, killedWorkers: 1)).IsLessThanOrEqualTo(has);
    }

    [Test]
    public async Task AGateLetsOnlyItsNumberOfCallsRun()
    {
        var gate = new SuiteGate(SuitePool.CheckConnections);
        (int running, int peak) = (0, 0);
        var full = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<int>[] calls = [.. Enumerable.Range(0, 64).Select(_ => gate.CallAsync(async () =>
        {
            int now = Interlocked.Increment(ref running);
            InterlockedMax(ref peak, now);
            HandleTrySetResult(full, now);

            await release.Task.WaitAsync(TimeSpan.FromSeconds(30));
            return Interlocked.Decrement(ref running);
        }))];
        await full.Task.WaitAsync(TimeSpan.FromSeconds(30));
        release.TrySetResult();
        await Task.WhenAll(calls);
        await Assert.That(peak).IsEqualTo(SuitePool.CheckConnections);

        static void HandleTrySetResult(TaskCompletionSource full, int now)
        {
            if (now == SuitePool.CheckConnections)
            {
                full.TrySetResult();
            }
        }
    }

    private static void InterlockedMax(ref int target, int value)
    {
        int seen = Volatile.Read(ref target);
        while (seen < value && Interlocked.CompareExchange(ref target, value, seen) is int now && now != seen)
        {
            seen = now;
        }
    }

    [GeneratedRegex("\"max_connections\": \"([0-9]+)\"")]
    private static partial Regex MaxConnections();
}
