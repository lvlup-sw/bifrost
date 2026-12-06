using Strategos.Builders;
using Strategos.Services.Compilation;

namespace Strategos.Services.Tests;

/// <summary>Exercises explicit labels, state-preserving outcomes and additive visit policy through the public builder.</summary>
public sealed class FluentGraphOptionsTests
{
    [Test]
    public async Task ExplicitForkArmsAndPoliciesPreserveSnapshots()
    {
        var host = Service.Create("exports");
        var flow = host.Workflow("copy", 1, new Schema<int>("count"))
            .ForkArms("load", new ForkArm("files", "left"), new ForkArm("metadata", "right"))
            .Step("left", "copy", Copy, "done", p => p.Timeout(TimeSpan.FromMinutes(1)))
            .Step("right", "copy", Copy, "done")
            .End("done");
        var first = ServiceCompiler.Compile(host.Build()).Service!;
        flow.WithPolicy("left", p => p.Retry(2, TimeSpan.Zero))
            .WithEdgeLabel("left", EdgeKind.Next, "copied");
        var updated = ServiceCompiler.Compile(host.Build()).Service!;
        var before = first.Transitions.Single();
        var after = updated.Transitions.Single();
        await Assert.That(after.Nodes["load"].Edges.Select(edge => (edge.Label, edge.Target)).SequenceEqual(
            new (string, string?)[] { ("files", "left"), ("metadata", "right") })).IsTrue();
        await Assert.That(before.Nodes["left"].Retry).IsNull();
        await Assert.That(after.Nodes["left"].Retry).IsEqualTo(new RetryPolicy(2, TimeSpan.Zero));
        await Assert.That(after.Nodes["left"].Timeout).IsEqualTo(before.Nodes["left"].Timeout);
        await Assert.That(after.FindEdge("left", EdgeKind.Next)!.Label).IsEqualTo("copied");
        await Assert.That(before.FindEdge("left", EdgeKind.Next)!.Label).IsEqualTo("next");
        await Assert.That(first.Digest).IsNotEqualTo(updated.Digest);

        await Assert.That(() => flow.WithEdgeLabel("load", EdgeKind.Next, "one")).Throws<ArgumentException>();
        await Assert.That(() => flow.WithPolicy("missing", p => p.Context("ctx"))).Throws<ArgumentException>();
        await Assert.That(() => flow.WithEdgeLabel("done", EdgeKind.Next, "one")).Throws<ArgumentException>();
        await Assert.That(ServiceCompiler.Compile(host.Build()).Service!.Digest).IsEqualTo(updated.Digest);
    }

    [Test]
    public async Task StatePreservingDispatchOutcomeKeepsItsLabelAndDestination()
    {
        var service = Service.Create("example");
        var count = new Schema<int>("count");
        var job = service.Job("count", 1, count, count).In(service.Pool("workers")).Handler("count");
        service.Workflow("run", 1, count).Dispatch("count", job, d => d
            .Request("request", Copy).Deadline("deadline", Deadline).OnSuccess("success", Add)
            .RouteOutcome(EdgeKind.Cancelled, "closed")).End("closed");
        var table = ServiceCompiler.Compile(service.Build()).Service!.Transitions.Single();
        var cancelled = table.FindEdge("count", EdgeKind.Cancelled)!;
        await Assert.That(cancelled.Function).IsNull();
        await Assert.That(cancelled.Target).IsEqualTo("closed");
        await Assert.That(cancelled.Label).IsEqualTo("cancelled");
        await Assert.That(table.Nodes["count"].Edges.Length).IsEqualTo(5);
    }

    private static int Copy(int value) => value;

    private static int Add(int value, int result) => value + result;

    private static DateTimeOffset Deadline(int state) => DateTimeOffset.UnixEpoch;
}
