using Bifrost.Services;
using Bifrost.Services.Routes;

namespace PrDelivery.Catalog;

/// <summary>
/// The deliver-pull-request workflow: an isolated worker builds a patch for one revision, and the run ends with
/// <see cref="PatchReady"/>. The publisher applies the patch only to the head it was built on.
/// </summary>
/// <remarks>Add review, approval or CI steps between the dispatch and the end as your process needs them.</remarks>
[Workflow("deliver-pull-request", 1, DeliveryCatalog.StateSchema)]
public sealed class DeliverPullRequest : WorkflowDefinition<DeliveryState>
{
    /// <inheritdoc/>
    public override void Define(WorkflowRoute<DeliveryState> flow) =>
        flow.StartWith(Prepare).FinishWith(Ready);

    /// <summary>Runs the prepare-patch job in an isolated worker.</summary>
    [Node("prepare-patch")]
    public Dispatch<DeliveryState, PatchRequest, Patch> Prepare { get; } = new()
    {
        Job = DeliveryCatalog.PreparePatch,
        Request = DeliveryCatalog.Request,
        OperationKey = DeliveryCatalog.Operation,
        AdmissionDeadline = DeliveryCatalog.Deadline,
        OnSuccess = DeliveryCatalog.AttachPatch,
        OnReviewRequired = DeliveryCatalog.AwaitReview,
    };

    /// <summary>Ends the run with the patch for the publisher.</summary>
    [Node("patch-ready")]
    public End<DeliveryState, PatchReady> Ready { get; } = new(DeliveryCatalog.PatchReadyMessage)
    {
        Emit = Emit,
    };

    /// <summary>Projects the terminal message from the final state.</summary>
    [Binding("delivery.emit-patch-ready")]
    public static PatchReady Emit(DeliveryState state, CompletionReceipt receipt) =>
        new(receipt.EmissionId, state.Revision, state.Patch ?? throw new InvalidOperationException("The run has no patch."));
}
