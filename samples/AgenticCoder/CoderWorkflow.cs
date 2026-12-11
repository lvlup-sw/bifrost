using AgenticCoder.State;
using AgenticCoder.Steps;
using Bifrost.Models;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace AgenticCoder;

[Workflow("agentic-coder", 1, "coder.run.v1")]
internal sealed class CoderWorkflow : WorkflowDefinition<CoderRun>
{
    internal const string ApprovalStepKey = "record-approval";
    internal const string RejectionStepKey = "record-rejection";
    internal const string RefinementKey = "refinement";
    internal const int MaxRefinementAttempts = 3;

    public override void Define(WorkflowRoute<CoderRun> flow)
    {
        flow.StartWith(Analyze).Then(Plan).Then(Refinement);
        flow.From(Refinement).Iterate(Generate).ExitTo(HumanReview);
        flow.From(Generate).Then(Test).Then(Review).Then(Refinement);
        flow.From(HumanReview).IfRejectedOrTimedOut(RecordRejection).Then(RecordApproval);
        flow.From(RecordApproval).Then(Complete);
        flow.From(RecordRejection).Then(Complete);
        flow.From(Complete).FinishWith(Done);
    }

    [Node("analyze")]
    public Dispatch<CoderRun, CoderState, CoderState> Analyze { get; } = new()
    {
        Job = CoderCatalog.Analyze,
        Request = Request,
        AdmissionDeadline = Deadline,
        OnSuccess = ApplyResult,
        OnFailure = EndAfterFailure,
        OnCancelled = EndAfterCancellation,
        OnReviewRequired = AwaitReview,
    };

    [Node("plan")]
    public Dispatch<CoderRun, CoderState, CoderState> Plan { get; } = new()
    {
        Job = CoderCatalog.Plan,
        Request = Request,
        AdmissionDeadline = Deadline,
        OnSuccess = ApplyResult,
        OnFailure = EndAfterFailure,
        OnCancelled = EndAfterCancellation,
        OnReviewRequired = AwaitReview,
    };

    [Node("generate")]
    public Dispatch<CoderRun, CoderState, CoderState> Generate { get; } = new()
    {
        Job = CoderCatalog.Generate,
        Request = Request,
        AdmissionDeadline = Deadline,
        OnSuccess = ApplyResult,
        OnFailure = EndAfterFailure,
        OnCancelled = EndAfterCancellation,
        OnReviewRequired = AwaitReview,
    };

    [Node("test")]
    public Dispatch<CoderRun, CoderState, CoderState> Test { get; } = new()
    {
        Job = CoderCatalog.Test,
        Request = Request,
        AdmissionDeadline = Deadline,
        OnSuccess = ApplyResult,
        OnFailure = EndAfterFailure,
        OnCancelled = EndAfterCancellation,
        OnReviewRequired = AwaitReview,
    };

    [Node("review")]
    public Dispatch<CoderRun, CoderState, CoderState> Review { get; } = new()
    {
        Job = CoderCatalog.Review,
        Request = Request,
        AdmissionDeadline = Deadline,
        OnSuccess = ApplyResult,
        OnFailure = EndAfterFailure,
        OnCancelled = EndAfterCancellation,
        OnReviewRequired = AwaitReview,
    };

    [Node("complete")]
    public Dispatch<CoderRun, CoderState, CoderState> Complete { get; } = new()
    {
        Job = CoderCatalog.Complete,
        Request = Request,
        AdmissionDeadline = Deadline,
        OnSuccess = ApplyResult,
        OnFailure = EndAfterFailure,
        OnCancelled = EndAfterCancellation,
        OnReviewRequired = AwaitReview,
    };

    [Node(RefinementKey)]
    public Loop<CoderRun> Refinement { get; } = new()
    {
        While = NeedsRefinement,
        MaxIterations = MaxRefinementAttempts,
    };

    [Node("human-review")]
    public Approval HumanReview { get; } = new()
    {
        RequiredGrant = "coder.review",
        Review = new ApprovalReview<HumanDeveloper>("human-developer")
        {
            Prompt = "Please review the generated code before marking as complete.",
            Options =
            [
                new("approve", "Approve", "Accept the implementation", ApprovalDecision.Approved),
                new("reject", "Reject", "Request changes", ApprovalDecision.Rejected),
            ],
        },
    };

    [Node(ApprovalStepKey)]
    public Step<CoderRun> RecordApproval { get; } = new() { Run = MarkApproved };

    [Node(RejectionStepKey)]
    public Step<CoderRun> RecordRejection { get; } = new() { Run = MarkRejected };

    [Node("done")]
    public End<CoderRun> Done { get; } = new();

    [Binding("coder.request")]
    internal static CoderState Request(CoderRun run) => run.State;

    [Binding("coder.deadline")]
    internal static DateTimeOffset Deadline(CoderRun run) => run.Deadline;

    [Binding("coder.apply-result")]
    internal static CoderRun ApplyResult(CoderRun run, CoderState result) => run with { State = result, PendingReview = null };

    /// <summary>Clears the review code when a step job fails, so a failed run shows no pending review.</summary>
    [Binding("coder.step-failed")]
    internal static CoderRun EndAfterFailure(CoderRun run, DispatchFailure failure) => run with { PendingReview = null };

    /// <summary>Clears the review code when a step job is cancelled.</summary>
    [Binding("coder.step-cancelled")]
    internal static CoderRun EndAfterCancellation(CoderRun run, DispatchCancellation cancellation) => run with { PendingReview = null };

    [Binding("coder.await-review")]
    internal static CoderRun AwaitReview(CoderRun run, DispatchReviewRequired review) => run with { PendingReview = review.Code };

    [Binding("coder.needs-refinement")]
    internal static bool NeedsRefinement(CoderRun run) => run.State.LatestTestResults?.Passed != true;

    [Binding("coder.mark-rejected")]
    internal static CoderRun MarkRejected(CoderRun run) => run with { State = run.State with { HumanApproved = false } };

    [Binding("coder.mark-approved")]
    internal static CoderRun MarkApproved(CoderRun run) => run with { State = run.State with { HumanApproved = true } };
}

internal sealed record CoderRun(CoderState State, DateTimeOffset Deadline, string? PendingReview = null);
