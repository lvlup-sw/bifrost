// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Collections.Concurrent;

using System.Text.Json;

using PostgresDispatchBench;

namespace Bifrost.DispatchBenchmarks.Tests;

/// <summary>Drives the load shapes against an engine in memory.</summary>
[NotInParallel]
public sealed class SuiteLoadTests
{
    private readonly ConcurrentDictionary<int, RunTimes> _store = new();

    [Test]
    public async Task ClosedKeepsTheLevelAndCountsTheWindow()
    {
        var load = new SuiteLoad(TestProfile.Load());
        await load.ClosedAsync(8, 0.1, 0.5, run => Execute(load, run, TimeSpan.FromMilliseconds(20), signals: 2));
        await load.DrainAsync(TerminalAsync);
        LoadResult result = load.Measure([.. _store.Values]);

        await Assert.That(_store.Count).IsEqualTo(load.Started);
        await Assert.That(result.WorkVerified).IsTrue();
        await Assert.That(result.InFlight!.Value).IsBetween(7.2, 8.8);
        await Assert.That(result.RunsPerS!.Value).IsEqualTo(result.Units / 0.5).Within(1e-9);
        await Assert.That(result.Units).IsLessThan(load.Started);
        await Assert.That(result.LatencyMs).IsNull();
    }

    [Test]
    public async Task ClosedWithoutARefillSignalIsNotVerified()
    {
        var load = new SuiteLoad(TestProfile.Load());
        await load.ClosedAsync(8, 0.1, 0.3, run => Execute(load, run, TimeSpan.FromMilliseconds(20), signals: 0));
        await load.DrainAsync(TerminalAsync);
        LoadResult result = load.Measure([.. _store.Values]);
        await Assert.That(load.Started).IsEqualTo(8);
        await Assert.That(result.WorkVerified).IsFalse();
    }

    [Test]
    public async Task ClosedTakesTheTotalOfAnotherProcess()
    {
        var load = new SuiteLoad(TestProfile.Load());
        long returned = 0;
        Task closed = load.ClosedAsync(4, 0, 0.3, async run =>
        {
            await Execute(load, run, TimeSpan.FromMilliseconds(5), signals: 0);
            Interlocked.Increment(ref returned);
        });
        while (!closed.IsCompleted)
        {
            load.RunsReturned(Interlocked.Read(ref returned));
            await Task.Delay(1);
        }

        await closed;
        await Assert.That(load.Started).IsGreaterThan(8);
    }

    /// <summary>The runs begin with the ramp and end 0.2 s into the window. The store timestamp of their start is late and does not count.</summary>
    [Test]
    public async Task ClosedCountsFromTheStartCallAndOnlyInTheWindow()
    {
        ConcurrentDictionary<int, long> calls = new();
        var load = new SuiteLoad(TestProfile.Load());
        await load.ClosedAsync(2, 0.2, 0.4, run => Task.FromResult(calls[run] = BenchLatency.NowUnixNs()));
        LoadResult half = load.Measure([.. calls.Select(call => new RunTimes(call.Key, call.Value + 400_000_000, call.Value + 400_000_000))]);
        await Assert.That((half.Units, half.WorkVerified)).IsEqualTo((2, false));
        await Assert.That(half.Basis).Matches(@"^a mean of (0\.9|1\.0|1\.1) of 2 runs was in flight$");
        await Assert.That(half.InFlight!.Value).IsBetween(0.9, 1.1);
        long now = BenchLatency.NowUnixNs();
        LoadResult full = load.Measure([new(0, now, now + 1), new(1, now, now + 1)]);
        await Assert.That((full.Units, full.InFlight!.Value, full.WorkVerified)).IsEqualTo((0, 2d, true));
    }

    [Test]
    public async Task FixedStartsItsCountInEachCallAndKeepsTheLevel()
    {
        var load = new SuiteLoad(TestProfile.Load());
        int inFlight = 0;
        int peak = 0;
        ConcurrentBag<int> started = [];
        Task Start(int run)
        {
            started.Add(run);
            int now = Interlocked.Increment(ref inFlight);
            InterlockedMax(ref peak, now);
            _ = Task.Run(async () =>
            {
                await Task.Delay(5);
                Interlocked.Decrement(ref inFlight);
                load.RunReturned(run);
            });
            return Task.CompletedTask;
        }

        await load.FixedAsync(3, 20, Start);
        await Assert.That(load.Started).IsEqualTo(20);
        await load.FixedAsync(3, 5, Start);
        await Assert.That(started.Order()).IsEquivalentTo(Enumerable.Range(0, 25));
        await Assert.That(load.Started).IsEqualTo(25);
        await Assert.That(peak).IsBetween(2, 6);
    }

    /// <summary>The profile has 4 producers. A load that keeps 12 runs in flight needs 12 clients when the start call lasts as long as the run.</summary>
    [Test]
    public async Task LoadsThatKeepRunsInFlightHaveOneClientForEachRunAndTheOthersHaveTheProducers()
    {
        await Assert.That(await PeakAsync((load, start) => load.ClosedAsync(12, 0, 0.3, start))).IsEqualTo(12);
        await Assert.That(await PeakAsync((load, start) => load.FixedAsync(12, 30, start))).IsEqualTo(12);
        await Assert.That(await PeakAsync((load, start) => load.OpenAsync(200, 0, 0.3, start))).IsEqualTo(4);
        await Assert.That(await PeakAsync((load, start) => load.ParkedAsync(12, 100, start, () => Task.FromResult(new ParkedProof(12, 0)), _ => Task.CompletedTask))).IsEqualTo(4);

        static async Task<int> PeakAsync(Func<SuiteLoad, Func<int, Task>, Task> run)
        {
            var load = new SuiteLoad(TestProfile.Load());
            int calls = 0;
            int peak = 0;
            await run(load, async index =>
            {
                InterlockedMax(ref peak, Interlocked.Increment(ref calls));
                await Task.Delay(50);
                Interlocked.Decrement(ref calls);
                load.RunReturned(index);
            });
            return peak;
        }
    }

    [Test]
    public async Task AClosedLoadWithSlowStartCallsIsStillVerified()
    {
        var load = new SuiteLoad(TestProfile.Load());
        await load.ClosedAsync(12, 0.1, 0.5, async run =>
        {
            long start = BenchLatency.NowUnixNs();
            await Task.Delay(40);
            _store[run] = new RunTimes(run, start, BenchLatency.NowUnixNs());
            load.RunReturned(run);
        });
        LoadResult result = load.Measure([.. _store.Values]);
        await Assert.That((result.WorkVerified, result.InFlight!.Value > 10.8)).IsEqualTo((true, true));
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ATimeoutNamesTheRunsThatAreNotTerminal(bool fromTheStore)
    {
        var load = new SuiteLoad(TestProfile.Load(timeoutS: 1));
        if (fromTheStore)
        {
            load.Finished = warmUp => Task.FromResult(warmUp ? [] : Enumerable.Range(0, 30).Except([3, 17]));
        }

        await load.FixedAsync(30, 30, run =>
        {
            if (run is not (3 or 17))
            {
                load.RunReturned(run);
            }

            return Task.CompletedTask;
        });
        await Assert.That(() => load.DrainAsync(() => Task.FromResult(28L))).Throws<TimeoutException>()
            .WithMessageMatching("28 of 30 started runs are terminal at the cell timeout. Started runs that are not terminal: 3, 17.");
    }

    [Test]
    public async Task ATimeoutInTheWarmUpNamesItsRunsAndLimitsTheList()
    {
        var load = new SuiteLoad(TestProfile.Load(timeoutS: 1)) { WarmUpRuns = 3, Finished = warmUp => Task.FromResult<IEnumerable<int>>(warmUp ? [0, 2] : []) };
        await Assert.That(() => load.WarmUpAsync(_ => Task.CompletedTask, () => Task.FromResult(2L))).Throws<TimeoutException>()
            .WithMessageMatching("*2 of 3 warm-up runs*Started warm-up runs that are not terminal: 1.");

        var many = new SuiteLoad(TestProfile.Load());
        await many.FixedAsync(50, 50, run =>
        {
            many.RunReturned(run < 10 ? run : 0);
            return Task.CompletedTask;
        });
        await Assert.That(await many.MissingAsync()).EndsWith(" 28, 29 and 20 more.");
    }

    [Test]
    public async Task ATimeoutNamesTheCallsThatDidNotReturnAndALostStoreAndTheLoadBeside()
    {
        var noisy = new SuiteLoad(TestProfile.Load(timeoutS: 1)) { Name = "noisy runs", Finished = _ => throw new IOException("the store is gone") };
        var quiet = new SuiteLoad(TestProfile.Load(timeoutS: 1)) { Name = "quiet runs", Finished = _ => Task.FromResult<IEnumerable<int>>([0]), Beside = noisy };
        await Assert.That(await quiet.MissingAsync()).IsEqualTo("No run was started since the warm-up.");
        await noisy.FixedAsync(1, 1, _ => Task.CompletedTask);
        await Assert.That(() => quiet.FixedAsync(2, 2, run => run == 1 ? Task.Delay(Timeout.Infinite) : Task.CompletedTask)).Throws<TimeoutException>().WithMessageMatching(
            "*did not end before the cell timeout. Start calls that did not return: 1. Started quiet runs that are not terminal: 1. The store did not name the terminal noisy runs: the store is gone");
    }

    /// <summary>A store that does not answer must not stop the timeout.</summary>
    [Test]
    public async Task ATimeoutEndsAReadOfTheStoreThatNeverAnswers()
    {
        var load = new SuiteLoad(TestProfile.Load(timeoutS: 1));
        await load.FixedAsync(1, 1, _ => Task.CompletedTask);
        await Assert.That(() => load.DrainAsync(NeverAsync).WaitAsync(TimeSpan.FromSeconds(10))).Throws<TimeoutException>()
            .WithMessageMatching("*store did not answer at the cell timeout. 1 runs were started, and the driver knows of no finished one.");

        static async Task<long> NeverAsync()
        {
            await Task.Delay(Timeout.Infinite);
            return 0;
        }
    }

    [Test]
    public async Task AFailedStartCallFailsAFixedLoadAtOnce()
    {
        var load = new SuiteLoad(TestProfile.Load());
        await Assert.That(() => load.FixedAsync(2, 50, run => run == 1 ? throw new IOException("refused") : Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(5)))
            .Throws<IOException>();
    }

    [Test]
    public async Task BacklogRefillsBetweenTheMarksWhileTheOtherLoadRuns()
    {
        var load = new SuiteLoad(TestProfile.Load(), 2);
        long returned = 0;
        int startedBefore = 0;
        long least = long.MaxValue;
        await load.BacklogAsync(20, 10, _ => Task.CompletedTask, async () =>
        {
            startedBefore = load.Started;
            for (int i = 0; i < 100; i++)
            {
                load.RunsReturned(++returned);
                await Task.Delay(1);
                least = Math.Min(least, load.Started - returned);
            }
        });
        await Assert.That(load.Producers).IsEqualTo(2);
        await Assert.That(startedBefore).IsEqualTo(20);
        await Assert.That(load.Started - 100).IsBetween(0, 22);
        await Assert.That(least).IsBetween(0, 10);
        await Assert.That(load.Started).IsGreaterThan(90);
    }

    [Test]
    public async Task AllProducersFillTheFirstBacklogAndAShareOfThemRefillsIt()
    {
        var load = new SuiteLoad(TestProfile.Load(), 2);
        int open = 0;
        int refilled = 0;
        int[] peak = [0, 0];
        var refill = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await load.BacklogAsync(
            20,
            10,
            async run =>
            {
                int now = Interlocked.Increment(ref open);
                InterlockedMax(ref peak[run < 20 ? 0 : 1], now);
                await Task.Delay(10);
                Interlocked.Decrement(ref open);
                if (run >= 20 && Interlocked.Increment(ref refilled) == 20)
                {
                    refill.TrySetResult();
                }
            },
            async () =>
            {
                load.RunsReturned(20);
                await refill.Task.WaitAsync(TimeSpan.FromSeconds(30));
            });
        await Assert.That((peak[0], peak[1])).IsEqualTo((4, 2));
    }

    /// <summary>Run 1 ends in the window for the engine, and its outbox row comes later than the window. Run 2 has its row before the end.</summary>
    [Test]
    public async Task ARunEndsWithItsOutboxRow()
    {
        var load = new SuiteLoad(TestProfile.Load());
        await load.ClosedAsync(3, 0, 0.1, _ => Task.CompletedTask);
        (long from, long to) = load.Window;
        RunTimes[] runs = [new(0, from, from + 2_000_000), new(1, from, to - 1_000_000), new(2, from, from + 9_000_000)];
        var written = new Dictionary<int, long> { [0] = from + 5_000_000, [1] = to, [2] = from + 8_000_000 };

        string row = Row(written);
        await Assert.That(row).StartsWith("a,tx-admit-emit,bifrost,pg,3,,2,3,");
        await Assert.That(row).Contains(",-1,,");
        await Assert.That(Row(written, inStep: true)).DoesNotContain(",-1,,");
        written.Remove(2);
        await Assert.That(() => Row(written)).Throws<InvalidOperationException>().WithMessageContaining("runs with an outbox row");

        string Row(Dictionary<int, long> rows, bool inStep = false) => SuiteOutbox.Set(
            new SuiteRow(1000).Set("arm", "a").Set("entry", "tx-admit-emit").Set("engine", "bifrost").Set("store", "pg").Set("depth", 3).Set("started", 3).Set("profile_sha256", "x"),
            load, runs, rows, inStep).CensusPassed().ToCsv();
    }

    /// <summary>Tenant 1 finishes only the runs 1 to 9 in the window, and tenant 0 finishes all 10.</summary>
    [Test]
    public async Task TenantColumnsUseTheWindowOfTheQuietLoad()
    {
        var quiet = new SuiteLoad(TestProfile.Load());
        await quiet.OpenAsync(100, 0, 0.2, _ => Task.CompletedTask);
        (long from, long to) = quiet.Window;
        RunTimes[] runs = [.. Enumerable.Range(0, 20).Select(run => new RunTimes(run, 1, run is 11 or 13 or 15 or 17 or 19 ? to + 1 : quiet.DueNs(run) + 1_000_000))];
        RunTimes[] noisy = [new(0, from - 5, from + 10), new(1, from - 5, to + 10), new(2, from + 10, to + 10), new(3, from - 5, from - 1)];

        await Assert.That(SuiteTenants.LeastBacklog(noisy, from, to)).IsEqualTo(2);
        await Assert.That(SuiteTenants.LeastBacklog([noisy[0], noisy[1]], from, to)).IsEqualTo(1);
        await Assert.That(SuiteTenants.Jain([10, 5])).IsEqualTo(225d / 250);
        await Assert.That(SuiteTenants.Jain([0, 0])).IsNull();

        string held = Tenants(cap: 2);
        await Assert.That(held).Contains(",0.9,");
        await Assert.That(held).Contains(",true,true,");
        await Assert.That(Tenants(cap: 3)).Contains(",false,true,");

        string Tenants(int cap) => SuiteTenants.Set(
            new SuiteRow(1).Set("arm", "a").Set("entry", "e").Set("engine", "x").Set("store", "s").Set("depth", 1).Set("profile_sha256", "0"),
            quiet, 2, cap, runs, noisy).Set("started", 24).CensusPassed().ToCsv();
    }

    [Test]
    public async Task OpenMeasuresFromTheDueTime()
    {
        var load = new SuiteLoad(TestProfile.Load());
        await load.OpenAsync(100, 0.1, 0.4, _ => Task.CompletedTask);
        await Assert.That(load.Started).IsEqualTo(50);
        await Assert.That(load.DueNs(10) - load.DueNs(0)).IsEqualTo(100_000_000);
        await Assert.That(Enumerable.Range(0, 60).Where(load.IsDueInWindow)).IsEquivalentTo(Enumerable.Range(10, 40));

        LoadResult fast = load.Measure([.. Enumerable.Range(0, 50).Select(run => new RunTimes(run, 1, load.DueNs(run) + 7_000_000))]);
        await Assert.That((fast.Units, fast.Saturated, fast.WorkVerified)).IsEqualTo((40, false, true));
        await Assert.That(fast.LatencyMs!.All(ms => Math.Abs(ms - 7) < 1e-6)).IsTrue();

        LoadResult slow = load.Measure([.. Enumerable.Range(0, 50).Select(run => new RunTimes(run, 1, load.DueNs(run) + 30_000_000))]);
        await Assert.That((slow.Saturated, slow.OnTime)).IsEqualTo((true, true));
    }

    [Test]
    public async Task OpenIsSaturatedWhenStartCallsAreLate()
    {
        var load = new SuiteLoad(TestProfile.Load());
        await load.OpenAsync(100, 0, 0.3, _ => Task.Delay(150));
        LoadResult result = load.Measure([.. Enumerable.Range(0, load.Started).Select(run => new RunTimes(run, 1, load.DueNs(run) + 1))]);
        await Assert.That((result.Saturated, result.OnTime, result.WorkVerified)).IsEqualTo((true, false, true));
        await Assert.That(result.Basis).Matches($"^\\d+ of {load.Started} start calls began within 100 ms of their due time, and 0 of {load.Started} runs were open at the end of the window$");
    }

    [Test]
    public async Task ParkedReleasesOnlyAfterTheProof()
    {
        var load = new SuiteLoad(TestProfile.Load());
        int polls = 0;
        bool proved = false;
        ConcurrentBag<bool> released = [];
        await load.ParkedAsync(20, 200, run => Task.CompletedTask,
            () =>
            {
                proved = ++polls == 3;
                return Task.FromResult(proved ? new ParkedProof(20, 0) : new ParkedProof(20, 1));
            },
            run =>
            {
                released.Add(proved);
                long now = BenchLatency.NowUnixNs();
                _store[run] = new RunTimes(run, 1, now);
                return Task.CompletedTask;
            });
        LoadResult result = load.Measure([.. _store.Values]);
        await Assert.That(released.Count(after => after)).IsEqualTo(20);
        await Assert.That((result.Units, result.WindowS, result.WorkVerified, result.Parked)).IsEqualTo((20, 0.1, true, new ParkedProof(20, 0)));
        await Assert.That(result.LatencyMs!.Min()).IsGreaterThanOrEqualTo(0);
    }

    [Test]
    [Arguments(19, 0)]
    [Arguments(21, 0)]
    [Arguments(20, 1)]
    public async Task ParkedFailsWithoutTheProof(long parked, long slots)
    {
        bool released = false;
        await Assert.That(() => new SuiteLoad(TestProfile.Load(timeoutS: 1)).ParkedAsync(20, 200, _ => Task.CompletedTask,
            () => Task.FromResult(new ParkedProof(parked, slots)),
            _ =>
            {
                released = true;
                return Task.CompletedTask;
            })).Throws<Exception>().WithMessageMatching("*parked proof failed*");
        await Assert.That(released).IsFalse();
    }

    [Test]
    public async Task TimersFailWhenTheProofIsLaterThanTheFirstDueTime()
    {
        ConcurrentDictionary<int, long> due = new();
        var load = new SuiteLoad(TestProfile.Load());
        await load.TimersAsync(10, 100, 0.2, (run, dueNs) => Task.FromResult(due[run] = dueNs), () => Task.FromResult(new ParkedProof(10, 0)));
        await Assert.That(due.All(item => item.Value == load.DueNs(item.Key))).IsTrue();
        await Assert.That(BenchLatency.NowUnixNs()).IsGreaterThanOrEqualTo(load.DueNs(9));

        var late = new SuiteLoad(TestProfile.Load());
        await Assert.That(() => late.TimersAsync(10, 100, 0.1, (_, _) => Task.CompletedTask,
                () => Task.FromResult(new ParkedProof(BenchLatency.NowUnixNs() < late.DueNs(0) ? 9 : 10, 0))))
            .Throws<InvalidOperationException>().WithMessageMatching("*10 of 10 runs are parked*at the deadline*");
    }

    [Test]
    public async Task DrainFailsForLostAndExtraRuns()
    {
        var load = new SuiteLoad(TestProfile.Load(timeoutS: 1));
        await load.OpenAsync(100, 0, 0.1, _ => Task.CompletedTask);
        await Assert.That(() => load.DrainAsync(() => Task.FromResult(9L))).Throws<TimeoutException>();
        await Assert.That(() => load.DrainAsync(() => Task.FromResult(11L))).Throws<InvalidOperationException>().WithMessageMatching("11 of 10 started runs are terminal.");
    }

    [Test]
    public async Task MeasureFailsForMissingRepeatedAndUnfinishedRuns()
    {
        var load = new SuiteLoad(TestProfile.Load());
        await load.OpenAsync(100, 0, 0.03, _ => Task.CompletedTask);
        long now = BenchLatency.NowUnixNs();
        RunTimes[] good = [new(0, now, now + 1), new(1, now, now + 1), new(2, now, now + 1)];
        await Assert.That(load.Measure(good).Units).IsEqualTo(3);
        await Assert.That(() => load.Measure(good[..2])).Throws<InvalidOperationException>();
        await Assert.That(() => load.Measure([.. good, good[1]])).Throws<InvalidOperationException>();
        await Assert.That(() => load.Measure([.. good[..2], new(2, now, 0)])).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task AFailedStartCallFailsTheLoad()
    {
        var load = new SuiteLoad(TestProfile.Load());
        await Assert.That(() => load.OpenAsync(100, 0, 5, run => run == 3 ? throw new IOException("refused") : Task.CompletedTask)).Throws<IOException>();
        await Assert.That(load.Started).IsEqualTo(0);
    }

    [Test]
    public async Task ClientsUseNoMoreConnectionsThanTheProducers()
    {
        var clients = new SuiteClients(TestProfile.Load());
        int calls = 0;
        int peak = 0;
        await Task.WhenAll(Enumerable.Range(0, 40).Select(_ => clients.CallAsync(async () =>
        {
            InterlockedMax(ref peak, Interlocked.Increment(ref calls));
            await Task.Delay(5);
            return Interlocked.Decrement(ref calls);
        })));
        await Assert.That(peak).IsEqualTo(4);
        await Assert.That(() => clients.CallAsync<int>(() => throw new IOException("refused"))).Throws<IOException>();
        await Assert.That(await Task.WhenAll(Enumerable.Range(0, 5).Select(call => clients.CallAsync(() => Task.FromResult(call))))).Count().IsEqualTo(5);
    }

    [Test]
    public async Task WarmUpRunsTheCountOfTheCellAndIgnoresRefillSignals()
    {
        using var settings = JsonDocument.Parse("""{ "arm": "a", "entry": "e", "code": "A1", "load": "closed", "depth": 1, "variant": "", "params": { "warmup_runs": 5 } }""");
        var cell = new SuiteCell(settings.RootElement);
        SuiteLoad load = new SuiteContext(TestProfile.Load(), cell, cell).Load;
        await load.WarmUpAsync(run => Execute(load, run, TimeSpan.FromMilliseconds(1), signals: 1), TerminalAsync);
        await Assert.That(_store.Keys.Order()).IsEquivalentTo([0, 1, 2, 3, 4]);
        await Assert.That(() => new SuiteLoad(TestProfile.Load()).WarmUpAsync(_ => Task.CompletedTask, TerminalAsync)).Throws<ArgumentOutOfRangeException>();
        await load.ClosedAsync(2, 0, 0.1, _ => Task.CompletedTask);
        await Assert.That(load.Started).IsEqualTo(2);
    }

    private static void InterlockedMax(ref int target, int value)
    {
        int seen;
        while ((seen = Volatile.Read(ref target)) < value && Interlocked.CompareExchange(ref target, value, seen) != seen)
        {
        }
    }

    private Task<long> TerminalAsync() => Task.FromResult<long>(_store.Count);

    private Task Execute(SuiteLoad load, int run, TimeSpan duration, int signals)
    {
        long start = BenchLatency.NowUnixNs();
        _ = Task.Run(async () =>
        {
            await Task.Delay(duration);
            _store[run] = new RunTimes(run, start, BenchLatency.NowUnixNs());
            for (int i = 0; i < signals; i++)
            {
                load.RunReturned(run);
            }
        });
        return Task.CompletedTask;
    }
}
