using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>Outcome of an authorized retry of a refused pending reservation.</summary>
public enum DurablePendingRecovery
{
    /// <summary>The original intent was reserved and its admission was queued.</summary>
    Queued,

    /// <summary>An actor already recovered this intent and its admission was queued.</summary>
    AlreadyQueued,

    /// <summary>The original pending admission limit is still exhausted.</summary>
    Full,

    /// <summary>The original deadline passed before recovery.</summary>
    Expired,

    /// <summary>The request does not name an eligible overloaded visit.</summary>
    Unavailable,
}

public sealed partial class DurableCoordinator
{
    /// <summary>The grant required to recover a pending admission that exceeded its budget.</summary>
    public const string RecoverPendingGrant = "workflow.recover-pending-admission";

    /// <summary>Requeues the exact original intent, deadline and identity after an authorized overload decision.</summary>
    public Task<DurablePendingRecovery> RecoverPendingAdmissionAsync(
        WorkflowRunIdentity run, DispatchAddress address, string actor, IReadOnlySet<string> grants,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(address);
        ArgumentException.ThrowIfNullOrWhiteSpace(actor);
        ArgumentNullException.ThrowIfNull(grants);
        if (!grants.Contains(RecoverPendingGrant, StringComparer.Ordinal))
        {
            throw new UnauthorizedAccessException("The actor lacks the pending admission recovery grant.");
        }

        return transactions.ExecuteScopedAsync(ExecutionTransaction.Resume, address.InvocationId, null,
            new RecoveryScope(address.Tenant, address.Scope),
            (context, ct) => EmbeddedWorkflowKernelStore.RecoverAdmissionAsync(context,
                transactions.DocumentStore.Options.DatabaseSchemaName, run, DurableWorkflowRunReader.Key(run), address, actor, ct), cancellationToken);
    }
}
