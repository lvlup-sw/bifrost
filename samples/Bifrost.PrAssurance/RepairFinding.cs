using Bifrost.Contracts;
using Strategos.Services;
using Strategos.Services.Routes;
using Routes = Strategos.Services.Routes;

namespace Strategos.PrAssurance;

[Routes.Workflow("repair-finding", 1, StateSchema)]
internal sealed class RepairFinding : Routes.WorkflowDefinition<RepairState>
{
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
    };

    [Node("approve-patch")]
    public Approval ApprovePatch { get; } = new()
    {
        RequiredGrant = ApplyGrant,
        Timeout = TimeSpan.FromHours(24),
    };

    [Node("publication-authorized")]
    public End<RepairState> Authorized { get; } = new();

    [Node("closed-without-change")]
    public End<RepairState> Closed { get; } = new();

    [Binding("repair.request")]
    internal static RepairRequest BuildRequest(RepairState state) => new(state.Snapshot, state.Summary);

    [Binding("repair.operation")]
    internal static OperationKey Operation(RepairState state) =>
        new("repair." + AssuranceIdentity.Digest(state.Snapshot.IdentityDigest(), RepairRequest.Finding));

    [Binding("repair.deadline")]
    internal static DateTimeOffset Deadline(RepairState state) => state.Deadline;

    [Binding("repair.attach-patch")]
    internal static RepairState AttachPatch(RepairState state, Patch patch) => state with { Candidate = patch };
}

internal sealed record RepairState(ReviewSnapshot Snapshot, string Summary, DateTimeOffset Deadline, Patch? Candidate = null);

internal sealed record RepairRequest(ReviewSnapshot Snapshot, string Summary)
{
    internal const string Finding = "summary-tabs";

    internal PatchCandidate BuildCandidate()
    {
        if (this.Summary is not { Length: <= 8192 } || !this.Summary.Contains('\t'))
        {
            throw new ArgumentException("The reviewed summary must contain the tab reported by the static review.");
        }

        return new(this.Snapshot, Finding, AssuranceIdentity.Digest(this.Summary), this.Summary.Replace('\t', ' '));
    }
}

internal sealed record Patch(ArtifactRefV1 Artifact);

internal sealed record PatchCandidate(ReviewSnapshot Snapshot, string Finding, string OriginalDigest, string Proposed);
