using Bifrost.Contracts;
using Bifrost.Services;
using Bifrost.Services.Routes;
using Routes = Bifrost.Services.Routes;

namespace Bifrost.PrAssurance;

[Workflow("repair-finding", 1, StateSchema)]
internal sealed class RepairFinding : Routes.WorkflowDefinition<RepairState>
{
    internal const string Finding = "summary-tabs";
    internal const string SpendGrant = "assurance.repair.spend";
    internal const string ApplyGrant = "assurance.repair.apply";
    internal const string StateSchema = "assurance.repair-state.v1";
    internal const string InputSchema = "assurance.repair-request.v1";
    internal const string ResultSchema = "assurance.patch.v1";

    public override void Define(WorkflowRoute<RepairState> flow)
    {
        flow.StartWith(AuthorizeSpend)
            .IfRejectedOrTimedOut(Closed)
            .Then(BuildCandidate)
            .Then(ApprovePatch)
            .IfRejectedOrTimedOut(Closed)
            .FinishWith(Authorized);
    }

    [Node("authorize-repair")]
    public Approval AuthorizeSpend { get; } = new()
    {
        RequiredGrant = SpendGrant,
        Timeout = TimeSpan.FromHours(24),
    };

    [Node("prepare-patch")]
    public Dispatch<RepairState, RepairRequest, Patch> BuildCandidate { get; } = new()
    {
        Job = AssuranceDefinition.PreparePatch,
        Request = BuildRequest,
        OperationKey = Operation,
        AdmissionDeadline = Deadline,
        OnSuccess = AttachPatch,
        OnFailure = EndAfterFailure,
        OnCancelled = EndAfterCancellation,
        OnReviewRequired = AwaitReview,
    };

    [Node("approve-patch")]
    public Approval ApprovePatch { get; } = new()
    {
        RequiredGrant = ApplyGrant,
        Timeout = TimeSpan.FromHours(24),
    };

    [Node("publication-authorized")]
    public End<RepairState, PatchAuthorized> Authorized { get; } = new(AssuranceMessages.Authorized)
    {
        Emit = AuthorizePatch,
    };

    [Node("closed-without-change")]
    public End<RepairState, RepairClosed> Closed { get; } = new(AssuranceMessages.Closed)
    {
        Emit = Close,
    };

    [Binding("assurance.emit-patch-authorized")]
    internal static PatchAuthorized AuthorizePatch(RepairState state, CompletionReceipt receipt) =>
        new(receipt.EmissionId, state.Snapshot, state.Candidate!.Artifact, receipt.Approval);

    [Binding("assurance.emit-repair-closed")]
    internal static RepairClosed Close(RepairState state, CompletionReceipt receipt) =>
        new(receipt.EmissionId, state.Snapshot, receipt.Approval);

    [Binding("repair.request")]
    internal static RepairRequest BuildRequest(RepairState state) => new(state.Snapshot, state.Summary);

    [Binding("repair.operation")]
    internal static OperationKey Operation(RepairState state) =>
        new(state.Operation);

    [Binding("repair.deadline")]
    internal static DateTimeOffset Deadline(RepairState state) => state.Deadline;

    /// <summary>Clears the review code when the patch job fails, so a failed run shows no pending review.</summary>
    [Binding("repair.patch-failed")]
    internal static RepairState EndAfterFailure(RepairState state, DispatchFailure failure) => state with { PendingReview = null };

    /// <summary>Clears the review code when the patch job is cancelled.</summary>
    [Binding("repair.patch-cancelled")]
    internal static RepairState EndAfterCancellation(RepairState state, DispatchCancellation cancellation) => state with { PendingReview = null };

    [Binding("repair.await-review")]
    internal static RepairState AwaitReview(RepairState state, DispatchReviewRequired review) => state with { PendingReview = review.Code };

    [Binding("repair.attach-patch")]
    internal static RepairState AttachPatch(RepairState state, Patch patch) => state with { Candidate = patch, PendingReview = null };
}

internal sealed record RepairState(
    ReviewSnapshot Snapshot, string Summary, DateTimeOffset Deadline, string Operation, Patch? Candidate = null, string? PendingReview = null);

internal sealed record RepairRequest(ReviewSnapshot Snapshot, string Summary)
{
    internal PatchCandidate BuildCandidate()
    {
        if (this.Summary is not { Length: <= 8192 } || !this.Summary.Contains('\t'))
        {
            throw new ArgumentException("The reviewed summary must contain the tab reported by the static review.");
        }

        return new(this.Snapshot, RepairFinding.Finding, AssuranceIdentity.Digest(this.Summary), this.Summary.Replace('\t', ' '));
    }
}

internal sealed record Patch(ArtifactRefV1 Artifact);

internal sealed record PatchCandidate(ReviewSnapshot Snapshot, string Finding, string OriginalDigest, string Proposed);
