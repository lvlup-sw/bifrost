using Bifrost.Services.Tests.Traces;
using Bifrost.Tests.Traces;

namespace Bifrost.Durable.Tests.Traces;

/// <summary>
/// Replays the golden traces on the durable planner. These cases need no database: they call the coordinator's
/// pure planning functions, which are the code that the extraction of task 2.3 replaces.
/// </summary>
public sealed class PlannerTraceReplayTests
{
    private const string Host = "planner";

    /// <summary>The traces that the planner host replays.</summary>
    public static IEnumerable<Func<TraceDocument>> PlannerTraces() =>
        TraceFiles.LoadAll(typeof(PlannerTraceReplayTests).Assembly)
            .Where(trace => trace.Hosts.Contains(Host))
            .Select<TraceDocument, Func<TraceDocument>>(trace => () => trace);

    /// <summary>The planner does what its golden trace recorded.</summary>
    [Test]
    [MethodDataSource(nameof(PlannerTraces))]
    public async Task PlannerReplaysTheGoldenTrace(TraceDocument trace)
    {
        var observed = PlannerTraceHost.Replay(trace);
        await TraceChecks.AssertEqualAsync(trace.Golden[Host], observed, trace.Name);
    }

    /// <summary>
    /// A broken control: with every guard answering the opposite, each trace that has a guard must stop matching its golden entry.
    /// </summary>
    [Test]
    public async Task ChangedGuardFailsTheReplayOfEveryGuardedTrace()
    {
        var guarded = TraceFiles.LoadAll(typeof(PlannerTraceReplayTests).Assembly)
            .Where(trace => trace.Hosts.Contains(Host) && trace.Workflows.SelectMany(w => w.Nodes).Any(n => n.Kind is "branch" or "loop"))
            .ToArray();
        await Assert.That(guarded.Length).IsGreaterThanOrEqualTo(4);
        foreach (var trace in guarded)
        {
            TraceObservation broken;
            try
            {
                broken = PlannerTraceHost.Replay(trace, TraceMutation.FlipGuards);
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
    [MethodDataSource(nameof(PlannerTraces))]
    public async Task GoldenTraceAgreesWithTheIndependentModel(TraceDocument trace)
    {
        var golden = trace.Golden[Host];
        var model = TraceStateModel.Run(trace);
        if (trace.Deviations.TryGetValue(Host, out string? reason))
        {
            await Assert.That(reason).IsNotEmpty();
            await Assert.That(golden.Terminal != model.Terminal || golden.State != model.State).IsTrue();
            return;
        }

        await Assert.That(golden.Terminal).IsEqualTo(model.Terminal);
        await Assert.That(golden.State).IsEqualTo(model.State);
        await Assert.That(TraceChecks.VisitsOfCalls(golden.Calls, trace.Unordered))
            .IsEquivalentTo(TraceChecks.VisitsOfLabels(model.Visits, trace.Unordered));
    }

    /// <summary>Writes the planner behaviour into the corpus file. It runs only when <c>BIFROST_TRACE_CAPTURE_DIR</c> names its folder.</summary>
    [Test]
    public async Task CapturePlannerGoldenTraces()
    {
        string? folder = Environment.GetEnvironmentVariable("BIFROST_TRACE_CAPTURE_DIR");
        if (string.IsNullOrEmpty(folder))
        {
            return;
        }

        string path = Path.Combine(folder, TraceFiles.CorpusFile);
        var corpus = new List<TraceDocument>();
        foreach (var document in TraceFiles.ReadCorpus(path))
        {
            if (!document.Hosts.Contains(Host))
            {
                corpus.Add(document);
                continue;
            }

            var observed = PlannerTraceHost.Replay(document);
            var golden = new Dictionary<string, TraceObservation>(document.Golden) { [Host] = observed };
            var deviations = new Dictionary<string, string>(document.Deviations);
            deviations.Remove(Host);
            if (Explain(document, observed, TraceStateModel.Run(document)) is { } reason)
            {
                deviations[Host] = reason;
            }

            corpus.Add(document with { Golden = golden, Deviations = deviations });
        }

        await File.WriteAllTextAsync(path, TraceFiles.WriteCorpus(corpus));
    }

    /// <summary>
    /// Names the known reason that the planner differs from the model, or null when they agree.
    /// A difference with no known reason fails the capture, so nobody records an unexplained difference by accident.
    /// </summary>
    private static string? Explain(TraceDocument document, TraceObservation observed, TraceModelResult model)
    {
        if (observed.Terminal == model.Terminal && observed.State == model.State)
        {
            return null;
        }

        if (document.Workflows.SelectMany(w => w.Nodes).Count(n => n.Deadline == "expired") > 64)
        {
            return "The expired-dispatch fold stops after 64 hops and fails the run. The model folds the whole chain.";
        }

        if (observed.Terminal == "Superseded" && observed.State != model.State)
        {
            return "A superseded outcome ends the visit and plans no successor, so the routed edge is never followed. The model follows it.";
        }

        if (observed.State == model.State && observed.Terminal is "Failure" or "Cancelled" or "ReviewRequired")
        {
            return "The planner reports the outcome of the last non-success dispatch as the run status, even when a routed edge reaches an end node. The model reports Success.";
        }

        throw new InvalidOperationException($"The planner differs from the model on '{document.Name}' with no known reason: {observed.Terminal} {observed.State} against {model.Terminal} {model.State}.");
    }
}
