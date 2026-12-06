using Bifrost.Contracts;
using Strategos.Services.Routes;

namespace Strategos.PrAssurance;

[Services.Routes.Workflow(AssuranceDefinition.Flow, 1, AssuranceDefinition.StateSchema)]
internal sealed class ReviewGeneration : WorkflowDefinition<ReviewState>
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
    };

    [Node("done")]
    public End<ReviewState> Done { get; } = new();
}
