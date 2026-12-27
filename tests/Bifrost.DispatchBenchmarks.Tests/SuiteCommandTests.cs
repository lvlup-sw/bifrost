// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using System.Text.Json;

using PostgresDispatchBench;

namespace Bifrost.DispatchBenchmarks.Tests;

/// <summary>Runs the driver interface with arms in memory.</summary>
[NotInParallel]
public sealed class SuiteCommandTests : IDisposable
{
    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory();
    private readonly Dictionary<string, SuiteArm> _arms = new()
    {
        ["good"] = Arm(true, context => context.Row("bifrost", context.Store.Text("postgres.npgsql")).Set("started", 4).Set(LoadResult.Fixed(context.Cell.Number("window_s"), [1], 1)).CensusPassed()),
        ["bad-census"] = Arm(false, context =>
        {
            SuiteCensus.Equal("open work", 0, 1);
            return context.Row("bifrost", "pg");
        }),
        ["no-census"] = Arm(true, context => context.Row("bifrost", "pg").Set("started", 4).Set(LoadResult.Fixed(1, [1], 1))),
        ["ignores-param"] = Arm(true, context => context.Row("bifrost", "pg").Set("started", 4).Set(LoadResult.Fixed(1, [1], 1)).CensusPassed()),
        ["stuck"] = new(NeverAsync<SuiteVerdict>, NeverAsync<SuiteRow>),
        ["no-setting"] = Arm(true, context => context.Row("bifrost", "pg").Set("recall", context.Cell.Number("absent"))),
    };

    public SuiteCommandTests()
    {
        File.WriteAllText(FileOf("profile.json"), TestProfile.Json());
        File.WriteAllText(FileOf("store.json"), """{ "postgres": { "npgsql": "pg" } }""");
        Environment.SetEnvironmentVariable("BENCH_PROFILE", FileOf("profile.json"));
    }

    public void Dispose() => _directory.Delete(recursive: true);

    [Test]
    public async Task RunWritesOneRowForEachCellInOrder()
    {
        await Assert.That(await CommandAsync("suite-run", "good", "good")).IsEqualTo(0);
        string[] lines = await File.ReadAllLinesAsync(FileOf("out"));
        await Assert.That(lines).Count().IsEqualTo(3);
        await Assert.That(lines[0]).IsEqualTo(string.Join(',', SuiteRow.Columns));
        await Assert.That(lines[1]).StartsWith("good,entry,bifrost,pg,1,v=1,1,4,2.5,");
        await Assert.That(lines[2]).StartsWith("good,entry,bifrost,pg,2,v=1,1,4,2.5,");
        await Assert.That(lines[1]).EndsWith("true,true," + TestProfile.Load().Sha256);
    }

    [Test]
    [Arguments("bad-census")]
    [Arguments("no-census")]
    [Arguments("no-setting")]
    [Arguments("ignores-param")]
    public async Task AFailedCellStopsTheRunWithoutARow(string arm)
    {
        await Assert.That(await CommandAsync("suite-run", "good", arm, "good")).IsEqualTo(1);
        await Assert.That(await File.ReadAllLinesAsync(FileOf("out"))).Count().IsEqualTo(2);
    }

    /// <summary>A param of the contract is in each cell, only the gate reads <c>min_window_s</c>, and only the relaxed arms use the <c>relaxed_</c> params.</summary>
    [Test]
    [Arguments("cap", "")]
    [Arguments("relaxed", "relaxed_stripes")]
    public async Task ACellNamesTheParamsThatItsDriverDoesNotUse(string arm, string left)
    {
        var cell = new SuiteCell(JsonSerializer.SerializeToElement(new
        {
            arm, entry = "entry", code = "C1", load = "open", depth = 1, variant = string.Empty,
            @params = new { warmup_runs = 3, window_s = 2.5, producers = 4, min_window_s = 0, relaxed_stripes = 16 },
        }));
        string unused = Unused();
        await Assert.That(unused).Contains(" window_s: expected 0, observed 1");
        await Assert.That(unused.Contains("relaxed_stripes", StringComparison.Ordinal)).IsEqualTo(left.Length > 0);
        await Assert.That((cell.Has("window_s"), cell.Number("window_s"))).IsEqualTo((true, 2.5));
        await Assert.That(Unused().Contains($" {left}: expected 0, observed 1", StringComparison.Ordinal)).IsEqualTo(left.Length > 0);

        string Unused()
        {
            try
            {
                cell.CheckParamsUsed(TestProfile.Load());
                return string.Empty;
            }
            catch (InvalidOperationException fault)
            {
                return fault.Message;
            }
        }
    }

    /// <summary>The harness kills a driver without a word, so the driver must stop itself and name the runs that are missing.</summary>
    [Test]
    [Arguments("suite-run", 1)]
    [Arguments("suite-probe", 0)]
    public async Task ACellThatDoesNotEndFailsAtItsTimeoutWithTheMissingRuns(string command, int lines)
    {
        await File.WriteAllTextAsync(FileOf("profile.json"), TestProfile.Json(timeoutS: 1));
        await Assert.That(await CommandAsync(command, "stuck", "good").WaitAsync(TimeSpan.FromSeconds(28))).IsEqualTo(1);
        await Assert.That(TestContext.Current!.GetErrorOutput()).Contains("stuck/entry/1/v=1 did not end before session.cell_timeout_s. Started runs that are not terminal: 1, 2.");
        await Assert.That(File.Exists(FileOf("out")) ? (await File.ReadAllLinesAsync(FileOf("out"))).Length : 0).IsEqualTo(lines);
    }

    [Test]
    public async Task AnUnknownArmOrAMissingProfileRunsNoCell()
    {
        await Assert.That(await CommandAsync("suite-run", "good", "unknown")).IsEqualTo(1);
        await Assert.That(File.Exists(FileOf("out"))).IsFalse();
        await Assert.That(await CommandAsync("suite-run")).IsEqualTo(1);
        await Assert.That(await SuiteCommand.RunAsync(["suite-run", "--store", FileOf("store.json")], _arms, Effective)).IsEqualTo(1);
        Environment.SetEnvironmentVariable("BENCH_PROFILE", null);
        await Assert.That(await CommandAsync("suite-run", "good")).IsEqualTo(1);
    }

    [Test]
    public async Task ProbeWritesOneVerdictForEachArm()
    {
        await Assert.That(await CommandAsync("suite-probe", "good", "good", "no-census")).IsEqualTo(0);
        await Assert.That(await CommandAsync("suite-probe", "good", "bad-census")).IsEqualTo(1);
        using var verdicts = JsonDocument.Parse(await File.ReadAllTextAsync(FileOf("out")));
        var root = new SuiteSettings("verdicts", verdicts.RootElement);
        await Assert.That(root.Text("profile_sha256")).IsEqualTo(TestProfile.Load().Sha256);
        await Assert.That((root.Int("effective.producers"), root.Int("effective.max_executing_handlers"), root.Int("effective.retry.max_attempts"))).IsEqualTo((4, 9, 3));
        await Assert.That((root.Get("arms.good.step_barrier_verified").GetBoolean(), root.Get("arms.bad-census.step_barrier_verified").GetBoolean())).IsEqualTo((true, false));
        await Assert.That(root.Text("arms.good.evidence")).IsEqualTo("saw it");
    }

    [Test]
    [Arguments("the settings are on. {checks}", false)]
    [Arguments("the step{(replay ? \" and turn\" : string.Empty)} committed", false)]
    [Arguments(" ", false)]
    [Arguments("the row was {\"run\":1} and the array was {1,2}", true)]
    public async Task AnEvidenceWithTheNameOfAValueFailsTheProbe(string evidence, bool passes)
    {
        _arms["good"] = Arm(true, _ => throw new NotSupportedException(), evidence);
        await Assert.That(await CommandAsync("suite-probe", "good")).IsEqualTo(passes ? 0 : 1);
        await Assert.That(File.Exists(FileOf("out"))).IsEqualTo(passes);
    }

    [Test]
    public async Task OnlyTheServerGarbageCollectorPassesOnMoreThanOneCpu()
    {
        await Assert.That(SuiteRuntime.GcMode).IsEqualTo(Environment.ProcessorCount > 1 ? "server" : "workstation");
        await Assert.That(() => SuiteRuntime.CheckGcMode("The driver", "workstation", 2)).Throws<InvalidOperationException>();
        SuiteRuntime.CheckGcMode("The driver", "workstation", 1);
    }

    [Test]
    public async Task ThePeakMemoryIsTheHighWaterMarkOfTheProcess()
    {
        await Assert.That(SuiteRuntime.PeakMemoryMb(["VmPeak:\t 9999999 kB", "VmHWM:\t  204800 kB", "VmRSS:\t  1024 kB"])).IsEqualTo(200);
        await Assert.That(SuiteRuntime.PeakMemoryMb(Environment.ProcessId)).IsGreaterThanOrEqualTo(10);
    }

    private static SuiteArm Arm(bool verified, Func<SuiteContext, SuiteRow> run, string evidence = "saw it") =>
        new(_ => Task.FromResult(new SuiteVerdict(verified, evidence)), context => Task.FromResult(run(context)));

    private static async Task<T> NeverAsync<T>(SuiteContext context)
    {
        context.Load.Finished = _ => Task.FromResult<IEnumerable<int>>([0]);
        await context.Load.FixedAsync(3, 3, _ => Task.CompletedTask);
        await Task.Delay(Timeout.Infinite);
        throw new NotSupportedException();
    }

    private static SuiteEffective Effective(BenchProfile profile) => new(9, 3, 0);

    private string FileOf(string name) => Path.Combine(_directory.FullName, name);

    private Task<int> CommandAsync(string command, params string[] arms)
    {
        File.WriteAllText(FileOf("cells.json"), JsonSerializer.Serialize(arms.Select((arm, index) =>
            new { arm, entry = "entry", code = "A1", load = "fixed", depth = index + 1, variant = "v=1", @params = new { warmup_runs = 3, window_s = 2.5 } })));
        return SuiteCommand.RunAsync([command, "--store", FileOf("store.json"), "--cells", FileOf("cells.json"), "--out", FileOf("out")], _arms, Effective);
    }
}
