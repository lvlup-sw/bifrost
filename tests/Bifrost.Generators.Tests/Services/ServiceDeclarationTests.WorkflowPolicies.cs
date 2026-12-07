using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task WorkflowPoliciesAndOrderedJoinsMatchThePortableGraph(string role)
    {
        var services = await VerifyServiceInputs(role, "WorkflowPolicies", "workflow-policies", "\n" + Fixture("WorkflowPoliciesBindings.cs.txt"));
        foreach (var service in services)
        {
            await Assert.That(service.Digest).IsEqualTo("42c611ef1d739b188732876495822cb162095e0e3b8ee6decd7931d1712f1169");
            var flow = service.Transitions.Single();
            var fork = flow.FindFork("fork")!;
            await Assert.That(string.Join(",", fork.Arms.Select(arm => arm.Label))).IsEqualTo("right,left");
            await Assert.That(string.Join(",", flow.Nodes["join"].JoinSources)).IsEqualTo("right,left");
            await Assert.That(flow.Nodes["join"].Function!.Id).IsEqualTo("count.merge");
            await Assert.That(flow.SelectBranch("decision", _ => true).Label).IsEqualTo("nonnegative");
            await Assert.That(flow.SelectBranch("decision", b => b.Id == "count.positive").Label).IsEqualTo("positive");
            await Assert.That(flow.SelectBranch("decision", _ => false).Target).IsEqualTo("reconcile");
            var dispatch = flow.Nodes["dispatch"];
            await Assert.That(dispatch.Retry).IsEqualTo(new RetryPolicy(3, TimeSpan.FromSeconds(4)));
            await Assert.That(dispatch.Timeout).IsEqualTo(TimeSpan.FromMinutes(2));
            await Assert.That(dispatch.Context).IsEqualTo("count.context");
            await Assert.That(dispatch.Diagnostic).IsEqualTo("count.diagnostic");
            await Assert.That(dispatch.Dispatch!.Operation).IsNull();
            foreach (var (kind, binding, target) in Outcomes)
            {
                var edge = flow.FindEdge("dispatch", kind)!;
                await Assert.That(edge.Function!.Id).IsEqualTo(binding);
                await Assert.That(edge.Target).IsEqualTo(target);
            }

            await Assert.That(flow.FindEdge("reconcile", EdgeKind.Rejected)!.Target).IsNull();
            await Assert.That(flow.FindEdge("final-step", EdgeKind.Next)!.Target).IsNull();
        }
    }

    private static readonly (EdgeKind Kind, string Binding, string? Target)[] Outcomes =
    [
        (EdgeKind.Success, "count.add", "decision"),
        (EdgeKind.Failure, "count.failure", "terminal"),
        (EdgeKind.Cancelled, "count.cancel", null),
        (EdgeKind.Superseded, "count.supersede", "dispatch"),
        (EdgeKind.ReviewRequired, "count.review", "reconcile"),
    ];
}
