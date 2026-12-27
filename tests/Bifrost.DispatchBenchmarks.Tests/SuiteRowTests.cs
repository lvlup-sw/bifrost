// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using PostgresDispatchBench;

namespace Bifrost.DispatchBenchmarks.Tests;

public sealed class SuiteRowTests
{
    [Test]
    public async Task HeaderIsTheHeaderOfTheContract()
    {
        string contract = await File.ReadAllTextAsync(Harness.PathOf("CONTRACT.md"));
        string block = contract[contract.IndexOf("arm,entry,engine", StringComparison.Ordinal)..];
        string header = block[..block.IndexOf("```", StringComparison.Ordinal)].Replace("\n", string.Empty, StringComparison.Ordinal);
        await Assert.That(string.Join(',', SuiteRow.Columns)).IsEqualTo(header);
    }

    [Test]
    [Arguments(1, 50, 1)]
    [Arguments(1, 99, 1)]
    [Arguments(4, 50, 2)]
    [Arguments(5, 50, 3)]
    [Arguments(100, 95, 95)]
    [Arguments(100, 99, 99)]
    [Arguments(101, 99, 100)]
    [Arguments(1000, 99, 990)]
    public async Task NearestRank(int count, int percent, double expected) =>
        await Assert.That(SuiteRow.NearestRank([.. Enumerable.Range(1, count).Select(value => (double)value)], percent)).IsEqualTo(expected);

    [Test]
    public async Task P99NeedsTheMinimumNumberOfSamples()
    {
        double[] samples = [.. Enumerable.Range(1, 100).Reverse().Select(value => (double)value)];
        await Assert.That(Cells(Row().SetLatency("wake_lag_", samples))["wake_lag_p99_ms"]).IsEqualTo("99");
        Dictionary<string, string> few = Cells(Row().SetLatency(string.Empty, samples[..99]).SetLatency("quiet_", samples[..99]));
        await Assert.That((few["p50_ms"], few["p95_ms"], few["p99_ms"], few["max_ms"], few["samples"])).IsEqualTo(("51", "96", string.Empty, "100", "99"));
        await Assert.That((few["quiet_p95_ms"], few["quiet_p99_ms"])).IsEqualTo(("96", string.Empty));
        await Assert.That(() => Row().SetLatency(string.Empty, [])).Throws<InvalidOperationException>();
        await Assert.That(() => Row().SetLatency("other_", samples)).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task AnEventBeforeItsDueTimeFails()
    {
        await Assert.That(() => Row().SetLatency("wake_lag_", [5, -2.5])).Throws<InvalidOperationException>();
        await Assert.That(Cells(Row().SetLatency("wake_lag_", [5, -1.5]))["wake_lag_p50_ms"]).IsEqualTo("-1.5");
        await Assert.That(Cells(Row().SetLatency("delivery_lag_", [5, -2.5]))["delivery_lag_p50_ms"]).IsEqualTo("-2.5");
    }

    [Test]
    public async Task CostIsDividedByAllStartedRunsAndUnmeasuredCostIsBlank()
    {
        Dictionary<string, string> cells = Cells(Row(started: null).Set(new SuiteCost(8, 20, null, 1000, null, 0, 6, 2)));
        await Assert.That(cells["started"]).IsEqualTo("8");
        await Assert.That((cells["commits_per_unit"], cells["stmts_per_unit"], cells["wal_b_per_unit"], cells["db_ms_per_unit"])).IsEqualTo(("2.5", string.Empty, "125", string.Empty));
        await Assert.That((cells["wal_syncs_per_unit"], cells["store_cpu_ms_per_unit"], cells["worker_cpu_ms_per_unit"])).IsEqualTo(("0", "0.75", "0.25"));
        await Assert.That(() => Row(started: null).Set(new SuiteCost(8, 20, null, 1000, null, 0, -1, 2))).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task ARowNeedsTheCensusAndEveryRequiredColumn()
    {
        SuiteRow row = new SuiteRow(1).Set("arm", "a").Set("entry", "e").Set("engine", "x").Set("store", "s").Set("depth", 1).Set("started", 2).Set("profile_sha256", "0")
            .Set(LoadResult.Fixed(1, [2, 3], minSamples: 3));
        await Assert.That(() => row.ToCsv()).Throws<InvalidOperationException>().WithMessageMatching("*census_verified*");
        await Assert.That(Cells(row.CensusPassed())["work_verified"]).IsEqualTo("false");
        await Assert.That(() => Row(started: null).ToCsv()).Throws<InvalidOperationException>().WithMessageMatching("*started*");
    }

    [Test]
    public async Task WrongColumnsAndValuesThrow()
    {
        await Assert.That(() => Row().Set("p90_ms", 1)).Throws<InvalidOperationException>();
        await Assert.That(() => Row().Set("depth", 2)).Throws<InvalidOperationException>();
        await Assert.That(() => Row().Set("jain", double.NaN)).Throws<InvalidOperationException>();
        await Assert.That(Row().Set("jain", (double?)null).ToCsv()).IsEqualTo(Row().ToCsv());
    }

    [Test]
    public async Task AValueWithACommaIsQuoted() =>
        await Assert.That(Row("a=\"1\",b=2").ToCsv()).StartsWith("arm,entry,bifrost,postgres-16,8,\"a=\"\"1\"\",b=2\",4,6,1,");

    internal static SuiteRow Row(string variant = "", double? started = 6) => new SuiteRow(100)
        .Set("arm", "arm").Set("entry", "entry").Set("engine", "bifrost").Set("store", "postgres-16").Set("depth", 8).Set("variant", variant)
        .Set("started", started).Set("profile_sha256", "0").Set(new LoadResult(4, 1, null, null, null, true)).CensusPassed();

    private static Dictionary<string, string> Cells(SuiteRow row) =>
        SuiteRow.Columns.Zip(row.ToCsv().Split(',')).ToDictionary(cell => cell.First, cell => cell.Second);
}
