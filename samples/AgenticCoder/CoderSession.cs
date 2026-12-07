using System.Security.Claims;
using AgenticCoder.State;
using Strategos.Execution;
using Strategos.Models;
using Strategos.Services;
using Strategos.Services.Routes;

namespace AgenticCoder;

/// <summary>Runs this sample's compiled transitions with its local workers and human review client.</summary>
internal static class CoderSession
{
    internal static async Task<CoderState> RunAsync(
        LocalDispatcher dispatcher,
        CoderState initialState,
        TimeProvider clock,
        ClaimsPrincipal reviewer,
        Func<ApprovalReviewContract, CoderState, CancellationToken, ValueTask<string>> choose,
        Action<string> visit,
        CancellationToken cancellationToken)
    {
        var run = new CoderRun(initialState, default);
        var graph = CoderCatalog.CompiledService;
        var table = graph.Transitions.Single();
        var workflow = new CoderWorkflow();
        var dispatches = new[] { workflow.Analyze, workflow.Plan, workflow.Generate, workflow.Test, workflow.Review, workflow.Complete }
            .ToDictionary(node => new VersionedKey(node.Job.Key, node.Job.Version));
        var completedIterations = 0;
        var current = table.Entry;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var node = table.Nodes[current];
            visit(current);
            EdgeKind outcome;
            switch (node.Kind)
            {
                case NodeKind.Dispatch:
                    var dispatch = dispatches[node.Dispatch!.Job];
                    run = run with { Deadline = clock.GetUtcNow().AddMinutes(1) };
                    var invocation = Guid.NewGuid();
                    var request = new LocalDispatchRequest<CoderState>("coder-sample", invocation, new(invocation.ToString("N")),
                        dispatch.AdmissionDeadline(run), dispatch.Request(run));
                    var admission = dispatcher.TryDispatch(dispatch.Job.ToTypedJob(), request, cancellationToken);
                    var ticket = admission.Ticket ?? throw new InvalidOperationException($"Dispatch of {current} failed: {admission.Outcome}.");
                    run = dispatch.OnSuccess(run, await ticket.Completion.WaitAsync(cancellationToken));
                    outcome = EdgeKind.Success;
                    break;
                case NodeKind.Loop when current == CoderWorkflow.RefinementKey:
                    var edge = table.SelectLoop(current, completedIterations, _ => workflow.Refinement.While(run));
                    if (edge.Kind == EdgeKind.Iterate)
                    {
                        completedIterations++;
                    }

                    current = edge.Target!;
                    continue;
                case NodeKind.Approval:
                    var review = CoderCatalog.ApprovalReviews.Single(description =>
                        description.Workflow == table.Key && description.Node == current);
                    if (!reviewer.Identities.Any(identity => identity.IsAuthenticated && identity.HasClaim("grant", node.ApprovalGrant!)))
                    {
                        throw new UnauthorizedAccessException($"The reviewer requires {node.ApprovalGrant}.");
                    }

                    var option = await choose(review, run.State, cancellationToken);
                    outcome = review.DecisionFor(option) == ApprovalDecision.Approved ? EdgeKind.Approved : EdgeKind.Rejected;
                    break;
                case NodeKind.Step when current == CoderWorkflow.ApprovalStepKey:
                    run = workflow.RecordApproval.Run(run);
                    outcome = EdgeKind.Next;
                    break;
                case NodeKind.Step when current == CoderWorkflow.RejectionStepKey:
                    run = workflow.RecordRejection.Run(run);
                    outcome = EdgeKind.Next;
                    break;
                case NodeKind.End:
                    return run.State;
                default:
                    throw new InvalidOperationException($"The AgenticCoder host has no implementation for {node.Kind}.");
            }

            current = table.FindEdge(current, outcome)?.Target
                ?? throw new InvalidOperationException($"Missing {outcome} transition from {current}.");
        }
    }
}
