using System.Runtime.CompilerServices;
using Bifrost.Tests.Traces;

namespace Bifrost.Services.Tests.Traces;

/// <summary>
/// Replays the golden traces on the local runner. The golden entries of the corpus hold what the code did before the planner
/// was extracted. The independent model holds what the workflow must do. A trace passes when the code equals its
/// golden entry, and the golden entry equals the model or names the defect that explains the difference.
/// </summary>
public sealed class TraceReplayTests
{
    private const string Host = "local";

    /// <summary>The corpus, loaded from the embedded files.</summary>
    public static IEnumerable<Func<TraceDocument>> LocalTraces() =>
        TraceFiles.LoadAll(typeof(TraceReplayTests).Assembly)
            .Where(trace => trace.Hosts.Contains(Host))
            .Select<TraceDocument, Func<TraceDocument>>(trace => () => trace);

    /// <summary>The local runner does what its golden trace recorded.</summary>
    [Test]
    [MethodDataSource(nameof(LocalTraces))]
    public async Task LocalRunnerReplaysTheGoldenTrace(TraceDocument trace)
    {
        using var cancel = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var observed = await LocalTraceHost.ReplayAsync(trace, cancel.Token);
        await TraceChecks.AssertEqualAsync(trace.Golden[Host], observed, trace.Name);
    }

    /// <summary>
    /// A broken control: with every guard answering the opposite, each trace that has a guard must stop matching its golden entry.
    /// A trace that the changed guard does not break would be worthless as an oracle.
    /// </summary>
    [Test]
    public async Task ChangedGuardFailsTheReplayOfEveryGuardedTrace()
    {
        var guarded = TraceFiles.LoadAll(typeof(TraceReplayTests).Assembly)
            .Where(trace => trace.Hosts.Contains(Host) && trace.Workflows.SelectMany(w => w.Nodes).Any(n => n.Kind is "branch" or "loop"))
            .ToArray();
        await Assert.That(guarded.Length).IsGreaterThanOrEqualTo(4);
        foreach (var trace in guarded)
        {
            using var cancel = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            TraceObservation? broken;
            try
            {
                broken = await LocalTraceHost.ReplayAsync(trace, cancel.Token, TraceMutation.FlipGuards);
            }
            catch (TraceScriptExhaustedException)
            {
                continue;
            }

            var golden = trace.Golden[Host];
            bool detected = broken.Terminal != golden.Terminal || broken.State != golden.State
                || string.Join(",", broken.Calls) != string.Join(",", golden.Calls);
            await Assert.That(detected).IsTrue().Because(trace.Name + " does not notice a changed guard");
        }
    }

    /// <summary>The golden trace equals the model, or the trace names the defect that makes them differ.</summary>
    [Test]
    [MethodDataSource(nameof(LocalTraces))]
    public async Task GoldenTraceAgreesWithTheIndependentModel(TraceDocument trace)
    {
        var golden = trace.Golden[Host];
        var model = TraceStateModel.Run(trace);
        if (trace.Deviations.TryGetValue(Host, out string? reason))
        {
            await Assert.That(reason).IsNotEmpty();
            await Assert.That(golden.Terminal != model.Terminal || golden.State != model.State)
                .IsTrue()
                .Because("a recorded deviation must still differ from the model, or it is stale");
            return;
        }

        await Assert.That(golden.Terminal).IsEqualTo(model.Terminal);
        await Assert.That(golden.State).IsEqualTo(model.State);
        await Assert.That(golden.RolledBack).IsEqualTo(model.RolledBack);
        await Assert.That(TraceChecks.VisitsOfCalls(golden.Calls, trace.Unordered)).IsEquivalentTo(TraceChecks.VisitsOfLabels(model.Visits, trace.Unordered));
    }

    /// <summary>The corpus covers every node kind, outcome edge, timeout, fold, retry key, selection and rollback that task 2.1 names.</summary>
    [Test]
    public async Task CorpusCoversWhatTheTaskNames()
    {
        var covered = TraceFiles.LoadAll(typeof(TraceReplayTests).Assembly)
            .SelectMany(trace => TraceCoverage.Of(trace))
            .ToHashSet(StringComparer.Ordinal);
        var missing = TraceCoverage.Required.Where(tag => !covered.Contains(tag)).ToArray();
        await Assert.That(missing).IsEmpty();
    }

    /// <summary>Each generated history records its seed, and the seed reproduces its script.</summary>
    [Test]
    public async Task GeneratedHistoriesRecordTheirSeed()
    {
        var generated = TraceFiles.LoadAll(typeof(TraceReplayTests).Assembly).Where(t => t.Name.StartsWith("generated-", StringComparison.Ordinal)).ToArray();
        await Assert.That(generated.Length).IsGreaterThanOrEqualTo(12);
        var catalog = TraceCatalog.All().ToDictionary(t => t.Name, StringComparer.Ordinal);
        foreach (var trace in generated)
        {
            await Assert.That(trace.Seed).IsNotNull();
            var regenerated = catalog[trace.Name];
            await Assert.That(regenerated.Seed).IsEqualTo(trace.Seed);
            await Assert.That(TraceFiles.Write(regenerated with { Golden = trace.Golden, Deviations = trace.Deviations }))
                .IsEqualTo(TraceFiles.Write(trace));
        }
    }

    /// <summary>The corpus is one file in its stable form: a capture that changes nothing writes the same bytes.</summary>
    [Test]
    public async Task CorpusFileIsInItsStableForm()
    {
        var assembly = typeof(TraceReplayTests).Assembly;
        using var stream = assembly.GetManifestResourceStream(TraceFiles.CorpusResource)!;
        using var reader = new StreamReader(stream);
        string text = await reader.ReadToEndAsync();
        await Assert.That(TraceFiles.WriteCorpus(TraceFiles.LoadAll(assembly))).IsEqualTo(text);
    }

    /// <summary>The model reads the data of a trace only. It must not call the code under test.</summary>
    [Test]
    public async Task StateModelDoesNotReferenceTheProduct()
    {
        string source = await File.ReadAllTextAsync(Path.Combine(SourceFolder(), "Shared", "TraceStateModel.cs"));
        var usings = source.Split('\n').Where(line => line.StartsWith("using ", StringComparison.Ordinal)).Select(line => line.Trim()).ToArray();
        await Assert.That(usings).IsEquivalentTo(["using System.Text.Json;"]);
        await Assert.That(source.Contains("TraceEval", StringComparison.Ordinal)).IsFalse();
    }

    private static string SourceFolder([CallerFilePath] string path = "") => Path.GetDirectoryName(path)!;
}
