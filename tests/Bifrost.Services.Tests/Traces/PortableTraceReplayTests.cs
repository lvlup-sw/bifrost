using System.Globalization;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Traces;

namespace Bifrost.Services.Tests.Traces;

/// <summary>
/// Replays the golden traces as format 4 programs on the local runner (task 2.6, DR-3, DR-4). The golden entries of the corpus hold
/// what the legacy catalog of each trace did. The same trace in portable form must do the same: the same terminal
/// outcome, state, operation keys, rollback and order of function calls. The two forms differ only in how a function
/// position is evaluated.
/// </summary>
public sealed class PortableTraceReplayTests
{
    private const string Host = "local";

    /// <summary>The corpus of the local host, loaded from the embedded files.</summary>
    public static IEnumerable<Func<TraceDocument>> LocalTraces() =>
        TraceFiles.LoadAll(typeof(PortableTraceReplayTests).Assembly)
            .Where(trace => trace.Hosts.Contains(Host))
            .Select<TraceDocument, Func<TraceDocument>>(trace => () => trace);

    /// <summary>The portable form of a trace does what the golden trace recorded for the legacy form.</summary>
    [Test]
    [MethodDataSource(nameof(LocalTraces))]
    public async Task PortableFormReplaysTheGoldenTrace(TraceDocument trace)
    {
        using var cancel = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var observed = await LocalTraceHost.ReplayAsync(trace, cancel.Token, portable: true);
        await TraceChecks.AssertEqualAsync(trace.Golden[Host], observed, trace.Name);
    }

    /// <summary>
    /// A broken control: with every guard expression negated, each trace that has a guard must stop matching its golden entry.
    /// </summary>
    [Test]
    public async Task NegatedGuardExpressionFailsTheReplayOfEveryGuardedTrace()
    {
        using var cancel = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var guarded = TraceFiles.LoadAll(typeof(PortableTraceReplayTests).Assembly)
            .Where(trace => trace.Hosts.Contains(Host) && trace.Workflows.SelectMany(w => w.Nodes).Any(n => n.Kind is "branch" or "loop"))
            .ToArray();
        await Assert.That(guarded.Length).IsGreaterThanOrEqualTo(4);
        foreach (var trace in guarded)
        {
            TraceObservation? broken;
            try
            {
                broken = await LocalTraceHost.ReplayAsync(trace, cancel.Token, TraceMutation.FlipGuards, portable: true);
            }
            catch (Exception)
            {
                continue;
            }

            var golden = trace.Golden[Host];
            bool detected = broken.Terminal != golden.Terminal || broken.State != golden.State
                || string.Join(",", broken.Calls) != string.Join(",", golden.Calls);
            await Assert.That(detected).IsTrue().Because(trace.Name + " does not notice a negated guard");
        }
    }

    /// <summary>
    /// Every trace of the local host has a portable form: each function of its catalog lowers to an expression, so the
    /// program has no binding of the host. The merge of a join reads the state of each arm with a <c>member</c> read of
    /// an element of <c>arms</c>, so the sum of the arms is portable.
    /// </summary>
    [Test]
    public async Task EveryLocalTraceLowersToAProgramWithoutHostFunctions()
    {
        var local = TraceFiles.LoadAll(typeof(PortableTraceReplayTests).Assembly).Where(trace => trace.Hosts.Contains(Host)).ToArray();
        foreach (var trace in local)
        {
            var lowered = TracePortableProgram.Lower(trace, TraceProgramBuilder.Build(trace).Service, TraceMutation.None);

            await Assert.That(lowered.Service.Graph.FormatVersion).IsEqualTo(4).Because(trace.Name);
            await Assert.That(lowered.Service.Coordinator.Bindings).IsEmpty().Because(trace.Name);
            await Assert.That(lowered.LegacyIds.Count).IsGreaterThan(0).Because(trace.Name);
        }

        await Assert.That(local.Length).IsEqualTo(38);
    }

    /// <summary>The merge of the fork-join trace adds the state of each arm, which it reads with one <c>member</c> read for each arm.</summary>
    [Test]
    public async Task TheJoinMergeReadsTheStateOfEachArm()
    {
        var trace = TraceFiles.LoadAll(typeof(PortableTraceReplayTests).Assembly).Single(t => t.Name == "fork-join-sum");
        var lowered = TracePortableProgram.Lower(trace, TraceProgramBuilder.Build(trace).Service, TraceMutation.None);
        var merge = lowered.Service.Graph.Workflows.SelectMany(workflow => workflow.Nodes).Single(node => node.Kind == NodeKind.Join).Function!;
        static string Arm(int position) =>
            "{\"kind\":\"member\",\"operand\":{\"kind\":\"binary\",\"left\":{\"input\":\"arms\",\"kind\":\"field\",\"path\":[]},\"op\":\"index\","
            + "\"right\":{\"kind\":\"literal\",\"value\":{\"type\":\"integer\",\"value\":" + position.ToString(CultureInfo.InvariantCulture) + "}}},\"path\":[\"state\"]}";

        await Assert.That(merge.Expression).IsEqualTo("{\"kind\":\"binary\",\"left\":" + Arm(0) + ",\"op\":\"add\",\"right\":" + Arm(1) + "}");
    }
}
