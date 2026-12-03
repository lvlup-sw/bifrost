using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Recovery;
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
        return transactions.ExecuteScopedAsync(
            ExecutionTransaction.Admit, address.InvocationId, incoming, new RecoveryScope(address.Tenant, address.Scope), (context, ct) => this.AdmitCoreAsync(context, message, ct),
            cancellationToken);
    }

    internal Task ReleasePendingInTransactionAsync(
        WorkflowTransactionContext context, WorkflowVisitDocument document, CancellationToken cancellationToken) =>
        allocator.CloseWorkflowPendingAsync(context.Transaction,
            DurableDispatchRoutes.Request(document.Visit.Intent, document.Route), cancellationToken);

    private async Task<AdmissionResult> AdmitCoreAsync(
        WorkflowTransactionContext context, DurableAdmissionMessage message, CancellationToken cancellationToken)
    {
        var address = message.Address;
        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId,
            cancellationToken).ConfigureAwait(false);
        var document = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken).ConfigureAwait(false);
        if (document?.Visit.Intent.Address != address)
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        if (document.Visit is { Phase: DispatchPhase.Completed, WorkId: null })
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        if (document.PendingOverloaded)
        {
            return new(AdmissionStatus.PendingOverloaded);
        }

        if (observed?.VisitGeneration != address.Generation)
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        if (document.Visit.Phase == DispatchPhase.AwaitingAdmission &&
            (document.WakeAt != message.WakeAt || document.WakeToken != message.WakeToken))
        {
            return new(AdmissionStatus.Full);
        }

        var request = DurableDispatchRoutes.Request(document.Visit.Intent, document.Route);
        if (document.Visit.Phase == DispatchPhase.AwaitingAdmission && !document.PendingReserved &&
            document.Visit.WorkId is null && observed.ActiveGeneration == address.Generation)
        {
            var adoption = await allocator.RecordWorkflowIntentAsync(context.Transaction, request, document.Route.Pending,
                document.Route.Priority, cancellationToken, adoptExisting: true).ConfigureAwait(false);
            if (adoption == IntentStatus.PendingOverloaded)
            {
                await this.DeferAsync(context, document, message, cancellationToken).ConfigureAwait(false);
                return new(AdmissionStatus.Full);
            }

            if (adoption is IntentStatus.Recorded or IntentStatus.Duplicate)
            {
                document = document with { PendingReserved = true };
                context.Documents.Store(document);
            }
        }

        var result = await allocator.AdmitWorkflowAsync(context.Transaction, request,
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
                    WakeToken = null,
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
            await this.DeferAsync(context, document, message, cancellationToken).ConfigureAwait(false);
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

    private async Task DeferAsync(
        WorkflowTransactionContext context, WorkflowVisitDocument document, DurableAdmissionMessage message, CancellationToken cancellationToken)
    {
        DateTimeOffset retry = this.clock.GetUtcNow().Add(Deferral);
        DateTimeOffset due = retry < document.Visit.Intent.AdmissionDeadline ? retry : document.Visit.Intent.AdmissionDeadline;
        var token = Guid.NewGuid();
        context.Documents.Store(document with { WakeAt = due, WakeToken = token });
        await context.Outbox.ScheduleAsync(message with { WakeAt = due, WakeToken = token }, due).ConfigureAwait(false);
        await context.ObserveWriteAsync("admission-retry", cancellationToken).ConfigureAwait(false);
    }
}
