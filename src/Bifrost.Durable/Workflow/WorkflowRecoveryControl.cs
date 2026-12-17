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
                var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, ct);
                if (visit?.Visit.Intent.Address != address || visit.Visit.WorkId != change.WorkId ||
                    visit.Origin is not null || visit.ForkArm is not null ||
                    !await access.AllowsAsync(principal, visit.Visit.Intent, change, ct)) return null;

                var history = visit.RecoveryDecisions;
                if (!history.IsDefaultOrEmpty)
                {
                    var prior = history.FirstOrDefault(item => item.Change.DecisionId == change.DecisionId);
                    if (prior is not null) return prior.Actor == principal.ActorId && prior.Change == change ? prior : null;
                }

                bool paused = !history.IsDefaultOrEmpty && history[^1].Change.Pause;
                if (paused == change.Pause) return null;
                var run = visit.Visit.Intent.Run;
                var state = await WorkflowActivationStore.LoadRunWithCursorAsync(context, WorkflowRunDocument.Key(run), ct);
                if (state?.Run != run || state.Revision != change.ExpectedRunRevision || state.TerminalOutcome is not null ||
                    state.CurrentInvocation != address.InvocationId || visit.Visit.Phase != DispatchPhase.AwaitingOutcome) return null;

                await using var update = new NpgsqlCommand("""
                    UPDATE bifrost_allocation.intent
                       SET external_recheck_at = CASE WHEN $6 THEN 'infinity'::timestamptz ELSE NULL END
                     WHERE tenant=$1 AND scope=$2 AND generation=$3 AND invocation_id=$4 AND work_id=$5
                       AND outcome_kind IS NULL AND (lease_expires_at IS NULL OR lease_expires_at <= clock_timestamp())
                       AND CASE WHEN $6 THEN external_recheck_at IS NULL OR external_recheck_at <= clock_timestamp()
                                ELSE external_recheck_at = 'infinity'::timestamptz END
                    RETURNING clock_timestamp()
                    """, context.Transaction.Connection, context.Transaction);
                update.Parameters.AddWithValue(address.Tenant);
                update.Parameters.AddWithValue(address.Scope);
                update.Parameters.AddWithValue(address.Generation);
                update.Parameters.AddWithValue(address.InvocationId);
                update.Parameters.AddWithValue(change.WorkId);
                update.Parameters.AddWithValue(change.Pause);
                if (await update.ExecuteScalarAsync(ct) is not DateTime now) return null;
                var decision = new WorkflowRecoveryDecision(change, principal.ActorId, checked(state.Revision + 1), now);
                context.Documents.Store(visit with { RecoveryDecisions = history.IsDefault ? [decision] : history.Add(decision) });
                context.Documents.Store(state with { Revision = decision.Revision });
                string eventName = change.Pause
                    ? deadLetter ? "DispatchDeadLettered" : "RecoveryPaused"
                    : "RecoveryReleased";
                context.Record(run, eventName, visit.Visit.Intent.Node, now, change.DecisionId);
                await context.ObserveWriteAsync("workflow-recovery-control", ct);
                return decision;
            }, cancellationToken);
    }
}
