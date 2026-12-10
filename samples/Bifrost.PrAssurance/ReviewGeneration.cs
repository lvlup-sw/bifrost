using Bifrost.Contracts;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.PrAssurance;

[Workflow(AssuranceDefinition.Flow, 1, AssuranceDefinition.StateSchema)]
internal sealed class ReviewGeneration : Services.Routes.WorkflowDefinition<ReviewState>
{
    public override void Define(WorkflowRoute<ReviewState> flow) =>
        flow.StartWith(Review).FinishWith(Done);

    [Node("review")]
    public Dispatch<ReviewState, ReviewRequest, ArtifactRefV1> Review { get; } = new()
    {
        Job = AssuranceDefinition.StaticReview,
        Request = AssuranceDefinition.Request,
        OperationKey = AssuranceDefinition.Operation,
        AdmissionDeadline = AssuranceDefinition.Deadline,
        OnSuccess = AssuranceDefinition.SelectEvidence,
        OnFailure = EndAfterFailure,
        OnCancelled = EndAfterCancellation,
        OnReviewRequired = AwaitReview,
    };

    [Node("done")]
    public End<ReviewState, ReviewAssessed> Done { get; } = new(AssuranceMessages.Assessed)
    {
        Emit = Assess,
    };

    [Binding("assurance.await-review")]
    internal static ReviewState AwaitReview(ReviewState state, DispatchReviewRequired review) => state with { PendingReview = review.Code };

    /// <summary>Clears the review code when the review job fails, so a failed run shows no pending review.</summary>
    [Binding("assurance.review-failed")]
    internal static ReviewState EndAfterFailure(ReviewState state, DispatchFailure failure) => state with { PendingReview = null };

    /// <summary>Clears the review code when the review job is cancelled.</summary>
    [Binding("assurance.review-cancelled")]
    internal static ReviewState EndAfterCancellation(ReviewState state, DispatchCancellation cancellation) => state with { PendingReview = null };

    [Binding("assurance.emit-review-assessed")]
    internal static ReviewAssessed Assess(ReviewState state, CompletionReceipt receipt) =>
        new(receipt.EmissionId, state.Snapshot, state.Evidence ?? throw new InvalidOperationException("Missing review evidence."));
}
