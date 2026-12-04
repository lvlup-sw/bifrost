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
        DurableAdmissionMessage message, Envelope? incoming = null, CancellationToken cancellationToken = default) =>
        this.DispatchAsync(message, incoming, null, cancellationToken);

    /// <summary>Defers a current admission while the host has paused new allocations.</summary>
    /// <remarks>Retained receipts can still be linked. Expired intents enter reconciliation.</remarks>
    public Task<AdmissionResult> DeferAdmissionAsync(
        DurableAdmissionMessage message, TimeSpan retryDelay, Envelope? incoming = null, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(retryDelay, TimeSpan.FromMicroseconds(1));
        return this.DispatchAsync(message, incoming, retryDelay, cancellationToken);
    }

    private Task<AdmissionResult> DispatchAsync(
        DurableAdmissionMessage message, Envelope? incoming, TimeSpan? pausedRetry, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        var address = message.Address;
        ArgumentNullException.ThrowIfNull(address);
        return DurableExecutionTelemetry.ObserveAdmissionAsync(() => transactions.ExecuteScopedAsync(
            ExecutionTransaction.Admit, address.InvocationId, incoming, new RecoveryScope(address.Tenant, address.Scope),
            (context, ct) => this.AdmitCoreAsync(context, message, pausedRetry, ct), cancellationToken));
    }

    internal async Task<AdmissionResult> AdmitCoreAsync(
        WorkflowTransactionContext context, DurableAdmissionMessage message, TimeSpan? pausedRetry, CancellationToken cancellationToken,
        WorkflowVisitDocument? staged = null)
    {
        var address = message.Address;
        var observed = await allocator.ObserveVisitAsync(context.Transaction, address.Tenant, address.Scope, address.InvocationId,
            cancellationToken).ConfigureAwait(false);
        var document = staged ?? await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken).ConfigureAwait(false);
        if (document?.Visit.Intent.Address != address)
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        if (document.Visit is { Phase: DispatchPhase.Completed, WorkId: null })
        {
            return new(AdmissionStatus.UnknownInvocation);
        }

        if (document.Origin?.Schedule is not null && document.Visit.WorkId is null)
        {
            // A pending scheduled visit may only be admitted together with settlement of its live occurrence claim.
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

        var request = DurableDispatchRoutes.Request(document);
        if (!pausedRetry.HasValue && document.Visit.Phase == DispatchPhase.AwaitingAdmission && !document.PendingReserved &&
            document.Visit.WorkId is null && observed.ActiveGeneration == address.Generation)
        {
            var adoption = await allocator.RecordWorkflowIntentAsync(context.Transaction, request, document.Route.Pending,
                document.Route.Priority, document.Route.Limits, cancellationToken, adoptExisting: true).ConfigureAwait(false);
            if (adoption == IntentStatus.PendingOverloaded)
            {
                await this.DeferAsync(context, document, message, Deferral, cancellationToken).ConfigureAwait(false);
                return new(AdmissionStatus.Full);
            }

            if (adoption is IntentStatus.Recorded or IntentStatus.Duplicate)
            {
                document = document with { PendingReserved = true };
                context.Documents.Store(document);
            }
        }

        var result = await allocator.AdmitWorkflowAsync(context.Transaction, request,
            document.Route.Limits, cancellationToken, allowNewAllocation: !pausedRetry.HasValue).ConfigureAwait(false);
        if (result.Receipt is { } receipt)
        {
            if (document.Visit.WorkId is { } linked && linked != receipt.WorkId)
            {
                throw new InvalidOperationException("The allocation receipt conflicts with the workflow visit link.");
            }

            if (document.Visit.Phase == DispatchPhase.AwaitingAdmission)
            {
                context.Documents.Store(document.LinkReceipt(receipt) with { WakeAt = null, WakeToken = null });
                await context.ObserveWriteAsync("workflow-link", cancellationToken).ConfigureAwait(false);
            }

            return result;
        }

        if (document.Visit.Phase != DispatchPhase.AwaitingAdmission)
        {
            return result;
        }

        if (result.Status == AdmissionStatus.ReplayWindowTooLong) return result;

        if (result.Status == AdmissionStatus.Full)
        {
            await this.DeferAsync(context, document, message, pausedRetry ?? Deferral, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            bool superseded = result.Status == AdmissionStatus.Superseded;
            context.Documents.Store(document with
            {
                Visit = document.Visit with { Phase = superseded ? DispatchPhase.Superseded : DispatchPhase.AwaitingReview },
                WakeAt = null,
                WakeToken = null,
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
        WorkflowTransactionContext context, WorkflowVisitDocument document, DurableAdmissionMessage message, TimeSpan retryDelay,
        CancellationToken cancellationToken)
    {
        var now = this.clock.GetUtcNow();
        var deadline = document.Visit.Intent.AdmissionDeadline;
        var due = retryDelay < deadline - now ? now.Add(retryDelay) : deadline;
        var token = Guid.NewGuid();
        context.Documents.Store(document with { WakeAt = due, WakeToken = token });
        await context.Outbox.ScheduleAsync(message with { WakeAt = due, WakeToken = token }, due).ConfigureAwait(false);
        await context.ObserveWriteAsync("admission-retry", cancellationToken).ConfigureAwait(false);
    }
}
