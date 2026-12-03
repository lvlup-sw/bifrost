using Strategos.Durable.Allocation;
using Strategos.Execution;
using Strategos.Execution.Continuation;

using Wolverine;

namespace Strategos.Durable.Workflow;

/// <summary>Admits a persisted intent under the original operation key, payload and deadline.</summary>
public sealed class DurableDispatcher(
    WorkflowTransactions transactions, PostgresAllocator allocator, TimeProvider? clock = null)
{
    private static readonly TimeSpan Deferral = TimeSpan.FromSeconds(1);
    private readonly TimeProvider clock = clock ?? TimeProvider.System;

    /// <summary>Stages a receipt link or a durable deferral or reconciliation case.</summary>
    public Task<AdmissionResult> AdmitAsync(
        DurableAdmissionMessage message, Envelope? incoming = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        var address = message.Address;
        ArgumentNullException.ThrowIfNull(address);
        return transactions.ExecuteAsync(
            ExecutionTransaction.Admit, address.InvocationId, incoming, (context, ct) => this.AdmitCoreAsync(context, message, ct),
            cancellationToken);
    }

    private async Task<AdmissionResult> AdmitCoreAsync(
        WorkflowTransactionContext context, DurableAdmissionMessage message, CancellationToken cancellationToken)
    {
        var address = message.Address;
        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId,
            cancellationToken).ConfigureAwait(false);
        var document = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken).ConfigureAwait(false);
        if (document?.Visit.Intent.Address != address || observed?.VisitGeneration != address.Generation)
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        if (document.Visit.Phase == DispatchPhase.AwaitingAdmission && document.WakeAt != message.WakeAt)
        {
            return new(AdmissionStatus.Full);
        }

        var result = await allocator.AdmitAsync(context.Transaction, DurableDispatchRoutes.Request(document.Visit.Intent, document.Route),
            document.Route.Limits, cancellationToken).ConfigureAwait(false);
        if (result.Receipt is { } receipt)
        {
            if (document.Visit.WorkId is { } linked && linked != receipt.WorkId)
            {
                throw new InvalidOperationException("The allocation receipt conflicts with the workflow visit link.");
            }

            if (document.Visit.Phase == DispatchPhase.AwaitingAdmission)
            {
                context.Documents.Store(document with
                {
                    Visit = document.Visit with { Phase = DispatchPhase.AwaitingOutcome, WorkId = receipt.WorkId },
                    WakeAt = null,
                });
                await context.ObserveWriteAsync("workflow-link", cancellationToken).ConfigureAwait(false);
            }

            return result;
        }

        if (document.Visit.Phase != DispatchPhase.AwaitingAdmission)
        {
            return result;
        }

        if (result.Status == AdmissionStatus.Full)
        {
            DateTimeOffset retry = this.clock.GetUtcNow().Add(Deferral);
            DateTimeOffset due = retry < document.Visit.Intent.AdmissionDeadline ? retry : document.Visit.Intent.AdmissionDeadline;
            context.Documents.Store(document with { WakeAt = due });
            await context.Outbox.ScheduleAsync(message with { WakeAt = due }, due).ConfigureAwait(false);
            await context.ObserveWriteAsync("admission-retry", cancellationToken).ConfigureAwait(false);
        }
        else
        {
            bool superseded = result.Status == AdmissionStatus.Superseded;
            context.Documents.Store(document with
            {
                Visit = document.Visit with { Phase = superseded ? DispatchPhase.Superseded : DispatchPhase.AwaitingReview },
                WakeAt = null,
            });
            if (!superseded)
            {
                await DurableWorkflowDocuments.OpenCaseAsync(context, address, 0, result.Status.ToString(), this.clock.GetUtcNow(),
                    cancellationToken).ConfigureAwait(false);
            }
        }

        return result;
    }
}
