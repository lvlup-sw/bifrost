// =============================================================================
// <copyright file="SupervisorStore.Kernel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>
/// A step of a kernel run that the attempt supervisor carries in a supervised pool (task 4.1 step (v-c)). A kernel run has
/// no visit document: the step is rebuilt from the run row, and the choices that the step pinned at its admission come
/// from the payload of its intent, so the supervisor never selects again.
/// </summary>
/// <param name="Run">The run, at the generation of the intent.</param>
/// <param name="ExpectedRevision">The revision of the run that the step continues.</param>
/// <param name="Payload">The step, rebuilt from the run row.</param>
/// <param name="Selection">The choices that the step pinned at its admission.</param>
/// <param name="View">
/// The view of a visit that the launch rules read: the route with the pinned resources, the pinned choices and the
/// grant of the intent. It is never stored.
/// </param>
/// <param name="RequiresInferenceEvidence">True when the completion of the job needs inference evidence.</param>
internal sealed record KernelSupervisedStep(
    WorkflowKernel.Run Run,
    int ExpectedRevision,
    EmbeddedKernelStepPayload Payload,
    PinnedSelection Selection,
    WorkflowVisitDocument View,
    bool RequiresInferenceEvidence)
{
    /// <summary>
    /// Gives the expected claim of the carrier for the outcome sink: the run, its revision, the address of the intent and
    /// the carrier work and lease that the supervisor holds (U-10, U-13).
    /// </summary>
    /// <param name="claim">The claim of the supervisor.</param>
    /// <returns>The expected claim.</returns>
    internal WorkflowKernel.CarrierStepClaim ClaimFor(SupervisedClaim claim)
    {
        ArgumentNullException.ThrowIfNull(claim);
        return new WorkflowKernel.CarrierStepClaim(
            this.Run,
            this.ExpectedRevision,
            claim.Address,
            new WorkflowKernel.CarrierLeaseClaim(WorkflowKernel.CarrierWorkId.From(claim.WorkId), WorkflowKernel.LeaseId.From(claim.LeaseId)));
    }
}

/// <summary>
/// The work that the attempt supervisor holds a claim for (task 4.1 step (v-c)): the visit document of a document run, or
/// the carried step of a kernel run. The set is closed: a caller handles each case through <see cref="Match{TResult}"/>.
/// </summary>
/// <remarks>
/// Both cases give <see cref="View"/>, the visit that the launch rules read. For a kernel run it is a view that is never
/// stored, built from the run row and the pinned choices of its intent.
/// </remarks>
[Bifrost.Conventions.ClosedOutcome]
internal abstract class SupervisedVisit
{
    private SupervisedVisit(WorkflowVisitDocument view)
    {
        this.View = view;
    }

    /// <summary>Gets the visit that the launch rules read.</summary>
    internal WorkflowVisitDocument View { get; }

    /// <summary>The case of a document run.</summary>
    /// <param name="document">The visit document.</param>
    /// <returns>The case.</returns>
    internal static SupervisedVisit Document(WorkflowVisitDocument document)
    {
        ArgumentNullException.ThrowIfNull(document);
        return new DocumentVisit(document);
    }

    /// <summary>The case of a carried step of a kernel run.</summary>
    /// <param name="step">The carried step.</param>
    /// <returns>The case.</returns>
    internal static SupervisedVisit Kernel(KernelSupervisedStep step)
    {
        ArgumentNullException.ThrowIfNull(step);
        return new KernelVisit(step);
    }

    internal abstract TResult Match<TResult>(Func<WorkflowVisitDocument, TResult> document, Func<KernelSupervisedStep, TResult> kernel);

    private sealed class DocumentVisit(WorkflowVisitDocument document) : SupervisedVisit(document)
    {
        internal override TResult Match<TResult>(Func<WorkflowVisitDocument, TResult> document, Func<KernelSupervisedStep, TResult> kernel) =>
            document(this.View);
    }

    private sealed class KernelVisit(KernelSupervisedStep step) : SupervisedVisit(step.View)
    {
        internal override TResult Match<TResult>(Func<WorkflowVisitDocument, TResult> document, Func<KernelSupervisedStep, TResult> kernel) =>
            kernel(step);
    }
}

/// <summary>The reads of the attempt supervisor that know both kinds of run (task 4.1 step (v-c)).</summary>
internal sealed partial class SupervisorStore
{
    /// <summary>
    /// Reads the work of a claim: the visit document of a document run, or else the carried step of a kernel run. The
    /// kernel read keeps the one lock order: the caller holds the generation row, this read takes the run row
    /// <c>FOR NO KEY UPDATE</c>, and the caller locks the intent after it. A kernel run that is no longer carried at the
    /// generation of the intent, with no kernel lease and with no other active work, gives null.
    /// </summary>
    /// <param name="context">The transaction of the caller.</param>
    /// <param name="address">The address of the claim.</param>
    /// <param name="workId">The work of the claim.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <param name="lockRun">False when the caller already holds the intent and must not lock the run.</param>
    /// <returns>The work, or null when neither kind of run holds it.</returns>
    internal async Task<SupervisedVisit?> LoadSupervisedVisitAsync(
        WorkflowTransactionContext context, DispatchAddress address, Guid workId, CancellationToken cancellationToken, bool lockRun = true)
    {
        var document = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
        if (document is not null)
        {
            return SupervisedVisit.Document(document);
        }

        return transactions.EmbeddedKernel is { } kernel &&
            await kernel.ReadSupervisedStepAsync(context.Transaction, address, workId, lockRun, cancellationToken) is { } step
            ? SupervisedVisit.Kernel(step)
            : null;
    }
}
