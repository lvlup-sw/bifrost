using System.Text;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>An operator request for one admitted workflow activity whose lease is absent or expired.</summary>
public sealed record WorkflowRecoveryChange(
    DispatchAddress Address, Guid WorkId, Guid DecisionId, long ExpectedRunRevision, bool Pause, string Reason);

/// <summary>A retained decision and the resulting run revision.</summary>
public sealed record WorkflowRecoveryDecision(WorkflowRecoveryChange Change, string Actor, long Revision, DateTimeOffset RecordedAt);

/// <summary>Authorizes a scoped operator against the actual persisted visit.</summary>
public interface IWorkflowRecoveryAccess
{
    /// <summary>Checks the authenticated actor and the exact action on this workflow.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, WorkflowRecoveryChange change, CancellationToken cancellationToken);
}

/// <summary>Controls recovery of the current single dispatch on a document-backed workflow.</summary>
/// <remarks>A pause blocks new claims. It never preempts an active owner, extends a deadline or suppresses reconciliation of external effects.</remarks>
public sealed class WorkflowRecoveryControl(WorkflowTransactions transactions, IWorkflowRecoveryAccess access)
{
    /// <summary>Opens one recovery hold for a dead-lettered workflow dispatch using its recorded work identifier.</summary>
    /// <remarks>Use the admission receipt's work ID as the message ID and include the address and run revision
    /// at publication. Only an authenticated dead-letter reader should report notices. Replaying the same notice
    /// returns the original decision even after an operator releases the hold.</remarks>
    public Task<WorkflowRecoveryDecision?> ReportDeadLetterAsync(RemoteJobPrincipal reader, DispatchAddress address,
        Guid messageId, long publishedRevision, CancellationToken cancellationToken = default) =>
        this.ChangeCoreAsync(reader, new WorkflowRecoveryChange(address, messageId, messageId, publishedRevision,
            true, "Dispatch dead-lettered. Review delivery before resuming."), true, cancellationToken);

    /// <summary>Returns the committed decision on success or exact replay. Unavailable, stale and unauthorized operations return null.</summary>
    public Task<WorkflowRecoveryDecision?> ChangeAsync(RemoteJobPrincipal principal, WorkflowRecoveryChange change,
        CancellationToken cancellationToken = default) =>
        this.ChangeCoreAsync(principal, change, false, cancellationToken);

    // All workflow claim paths already check external_recheck_at. Preserve the expired
    // lease identity for the attempt journal and never overwrite a future provider wake.
    private Task<WorkflowRecoveryDecision?> ChangeCoreAsync(RemoteJobPrincipal principal, WorkflowRecoveryChange change,
        bool deadLetter, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(change);
        ArgumentNullException.ThrowIfNull(change.Address);
        var address = change.Address;
        ArgumentException.ThrowIfNullOrWhiteSpace(change.Reason);
        ArgumentException.ThrowIfNullOrWhiteSpace(principal.ActorId);
        if (change.WorkId == Guid.Empty || change.DecisionId == Guid.Empty || address.InvocationId == Guid.Empty ||
            change.ExpectedRunRevision is < 1 or long.MaxValue || change.Reason.Contains('\0') || principal.ActorId.Contains('\0') ||
            Encoding.UTF8.GetByteCount(change.Reason) > 1024 || Encoding.UTF8.GetByteCount(principal.ActorId) > 512)
            throw new ArgumentException("Supply the visit, work, decision, revision and a bounded actor and reason.", nameof(change));
        if (principal.TenantId != address.Tenant || (!deadLetter && change.DecisionId == change.WorkId)) return Task.FromResult<WorkflowRecoveryDecision?>(null);

        return transactions.ExecuteScopedAsync<WorkflowRecoveryDecision?>(
            ExecutionTransaction.Resume, address.InvocationId, null, new RecoveryScope(address.Tenant, address.Scope),
            async (context, ct) =>
            {
                var generation = await PostgresAllocator.LockGenerationAsync(context.Transaction, address.Tenant, address.Scope, ct);
                if (generation != address.Generation) return null;
                if (transactions.EmbeddedKernel is not { IsReady: true } kernel ||
                    await kernel.ReadSupervisedStepAsync(context.Transaction, address, change.WorkId, lockRun: true, ct) is not { } step ||
                    step.Payload.Intent.Address != address ||
                    !await access.AllowsAsync(principal, step.Payload.Intent, change, ct))
                {
                    return null;
                }

                var decision = await EmbeddedWorkflowKernelStore.ChangeRecoveryAsync(
                    context, step.Payload.Intent.Run, change, principal.ActorId, deadLetter, ct);
                if (decision is not null)
                {
                    await context.ObserveWriteAsync("workflow-recovery-control", ct);
                }

                return decision;
            }, cancellationToken);
    }
}
