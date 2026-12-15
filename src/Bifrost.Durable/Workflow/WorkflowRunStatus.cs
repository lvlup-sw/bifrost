using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Marten;

namespace Bifrost.Durable.Workflow;

internal abstract record WorkflowRunStatus
{
    private WorkflowRunStatus() { }

    internal sealed record Open : WorkflowRunStatus;
    internal sealed record Review : WorkflowRunStatus;
    internal sealed record RollingBack : WorkflowRunStatus;
    internal sealed record Terminal(EdgeKind Outcome) : WorkflowRunStatus;

    internal static WorkflowRunStatus Classify(long generation, long? active, string? node, Guid? invocation,
        EdgeKind? outcome, WorkflowRollbackState? rollback, bool awaitingReview)
    {
        if (generation < 1 || active is null || active < generation)
        {
            throw new UnauthorizedAccessException("Workflow unavailable.");
        }

        if (invocation.HasValue && node is null ||
            rollback is { Completed: true } && (outcome != rollback.FinalOutcome || node is not null))
        {
            throw new InvalidOperationException("Inconsistent workflow cursor or rollback.");
        }

        if (outcome is not null and not EdgeKind.ReviewRequired)
        {
            if (node is not null || awaitingReview ||
                outcome is not (EdgeKind.Success or EdgeKind.Failure or EdgeKind.Cancelled or EdgeKind.Superseded or EdgeKind.TimedOut))
            {
                throw new InvalidOperationException("Inconsistent workflow terminal outcome.");
            }

            return new Terminal(outcome.Value);
        }

        if (outcome is null && node is null && rollback is null && !awaitingReview)
        {
            return new Terminal(EdgeKind.Success);
        }

        if (active > generation)
        {
            return new Terminal(EdgeKind.Superseded);
        }

        if (awaitingReview || outcome == EdgeKind.ReviewRequired)
        {
            return new Review();
        }

        return rollback is { Completed: false } ? new RollingBack() : new Open();
    }

    internal static async ValueTask<bool> AwaitingReviewAsync(IQuerySession session, Guid? invocation, CancellationToken token) =>
        invocation is { } id && await session.Query<WorkflowVisitDocument>()
            .AnyAsync(row => row.Id == id && row.Visit.Phase == DispatchPhase.AwaitingReview, token);
}
